"""
模型级可用性检测（清单核对 + 真实调用统计 + 可选极小探测）
========================================================
供应商层已经有 health_monitor（轻量 TCP 探测），但「某个模型本身还能不能用」
是另一回事：供应商可达不代表模型没被上游下架。本模块补这一层，判据按成本从低到高：

1. **清单核对**：定期复用 model_probe.probe_channel() 拉上游 /models，核对池内模型
   是否还在。只有 source=upstream 的清单算权威；web 内置清单 / mobilework 配置表
   回退不算权威，避免把「没有发现接口」误判成「模型下架」。不产生 token 费用。
2. **真实调用统计**：路由层每次请求结果喂进来，按 (模型, 供应商) 聚合成功率。
   样本不足 min_calls 时不判定，避免个别失败把模型打红。同样不产生额外费用。
3. **极小探测**（默认关闭）：对没有真实调用样本的模型发 max_tokens=1 的 chat。
   **即使权威清单里存在也会探**——上游「列得出但没人服务」时会返回
   `所有指定模型均无可用提供商`，只靠清单会误判正常。web 风控通道一律跳过。

状态（每个 模型@供应商 一项）：
  ok            清单在 / 成功率达标
  missing       权威清单里已无此模型（默认自动从对外列表移除）
  failing       成功率低于阈值（默认只告警，不自动停用）
  unverified    无权威清单也无调用样本
  probe_failed  极小探测失败（开启探测时拦截）
  offline       模型未就绪/离线（如 "This model is not ready."，始终拦截）

配置段（config.model_health）：
  enabled              bool    默认 True
  interval             int     检测间隔秒，最小 30，默认 300
  catalog_check        bool    是否做清单核对，默认 True
  min_calls            int     成功率判定最小样本数，默认 5
  min_success_rate     float   成功率下限 0~1，默认 0.6
  auto_disable_missing bool    权威清单确认下架即停用，默认 True
  auto_disable_failing bool    成功率低也停用，默认 False（噪声大）
  probe                dict    {enabled:false, max_tokens:1, timeout:10}
"""
import collections
import threading
import time

from model_probe import probe_channel

# 动态选路用滑动窗口：服务端只留最近这么久的样本，超时自动淘汰。
# 1 小时足够覆盖 30 分钟窗口 + 一点余量，避免无限增长。
SAMPLE_TTL = 3600
SAMPLE_MAX = 2000

# 额度标注的有效期（覆盖 MiniMax 的 5 小时限额窗口 + 余量）。
# 额度是账户级周期问题：即使一直没有新真实调用来解除标注，超过这个时长
# 也自动失效，避免状态永久卡在「额度已用尽」。
QUOTA_STATE_TTL = 6 * 3600

# 模型离线标注的有效期。离线是「服务暂时没加载/没起来」，加载完成后下一次
# 成功调用或极小探测会立刻解除；TTL 只兜底没有新证据的长时间场景。
OFFLINE_STATE_TTL = 30 * 60

# 真实调用样本的新鲜度：超过此时长后，极小探测不再被旧样本屏蔽，
# 让「之前能用、现在离线」的模型能被探测发现。与 probe_ttl 同量级。
CALL_FRESH_TTL = 10 * 60

# 模型离线/未就绪：本地模型服务（strata 等）还没把权重加载好时返回
# "This model is not ready."；这是模型当前不可用，不是网络故障也不是额度。
OFFLINE_ERROR_HINTS = (
    "not ready", "not loaded", "not loading", "not available",
    "模型未加载", "模型未就绪", "模型加载中", "未就绪",
)

# 额度/限流类错误：账户本周期的配额用完，不是模型本身坏了。
# 这类失败不能进健康度分子分母，否则额度恢复后健康度被历史失败永久拖低
# （MiniMax 每 5 小时限额，实测会返回「Token Plan 用量上限 (2056)」）。
QUOTA_ERROR_HINTS = (
    "token plan", "用量上限", "额度已用", "额度不足", "配额已用",
    "insufficient_quota", "quota exceeded", "rate limit",
    "too many requests", "(2056)", "429",
)


def is_quota_exhausted(error):
    """错误文本是否属于额度/限流耗尽（区别于网络错误、模型下架）。"""
    s = str(error or "").lower()
    return any(h in s for h in QUOTA_ERROR_HINTS) if s else False


def is_model_offline(error):
    """错误文本是否属于模型未就绪/离线（本地模型服务尚未加载权重等）。"""
    s = str(error or "").lower()
    return any(h in s for h in OFFLINE_ERROR_HINTS) if s else False

DEFAULT_CONFIG = {
    "enabled": True,
    "interval": 300,
    "catalog_check": True,
    "min_calls": 5,
    "min_success_rate": 0.6,
    "auto_disable_missing": True,
    "auto_disable_failing": False,
    "probe": {"enabled": False, "max_tokens": 1, "timeout": 10},
}


def normalize_config(raw):
    """把任意输入归一化为合法的 model_health 配置（与 config_editor 同口径）。"""
    if not isinstance(raw, dict):
        raw = {}

    def _int(key, default, minimum):
        try:
            v = int(raw.get(key, default))
        except (TypeError, ValueError):
            v = default
        return max(minimum, v)

    def _float(key, default, lo, hi):
        try:
            v = float(raw.get(key, default))
        except (TypeError, ValueError):
            v = default
        return min(hi, max(lo, v))

    def _bool(key, default):
        v = raw.get(key, default)
        if isinstance(v, bool):
            return v
        if isinstance(v, str):
            return v.strip().lower() in ("1", "true", "yes", "on", "y", "是")
        return default

    raw_probe = raw.get("probe")
    if not isinstance(raw_probe, dict):
        raw_probe = {}
    return {
        "enabled": _bool("enabled", DEFAULT_CONFIG["enabled"]),
        "interval": _int("interval", DEFAULT_CONFIG["interval"], 30),
        "catalog_check": _bool("catalog_check", DEFAULT_CONFIG["catalog_check"]),
        "min_calls": _int("min_calls", DEFAULT_CONFIG["min_calls"], 1),
        "min_success_rate": _float("min_success_rate",
                                   DEFAULT_CONFIG["min_success_rate"], 0.0, 1.0),
        "auto_disable_missing": _bool("auto_disable_missing",
                                      DEFAULT_CONFIG["auto_disable_missing"]),
        "auto_disable_failing": _bool("auto_disable_failing",
                                      DEFAULT_CONFIG["auto_disable_failing"]),
        "probe": {
            "enabled": _bool_probe(raw_probe, "enabled", False),
            "max_tokens": max(1, _int_probe(raw_probe, "max_tokens", 1)),
            "timeout": max(1, _int_probe(raw_probe, "timeout", 10)),
        },
    }


def _bool_probe(d, key, default):
    v = d.get(key, default)
    if isinstance(v, bool):
        return v
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "yes", "on", "y", "是")
    return default


def _int_probe(d, key, default):
    try:
        return int(d.get(key, default))
    except (TypeError, ValueError):
        return default


class ModelHealth:
    """模型级检测状态机。线程安全；回调保证热重载后指向新池子/新配置。"""

    def __init__(self, config=None, get_pool=None, get_config=None, log=None,
                 is_quiet=None):
        self.cfg = normalize_config(config)
        self._get_pool = get_pool or (lambda: None)
        self._get_config = get_config or (lambda: {})
        self._is_quiet = is_quiet or (lambda: False)
        self._log = log
        self._lock = threading.RLock()
        # (model, cid) -> {"ok": int, "fail": int, "last_error": str,
        #                   "last_latency": float, "latency_sum": float,
        #                   "latency_n": int}
        self._calls = {}
        # (model, cid) -> 清单核对结果
        self._catalog = {}
        # (model, cid) -> 极小探测结果
        self._probe = {}
        # (model, cid) -> 综合判定快照
        self._states = {}
        # (model, cid) -> 累计健康度：探测存活数 / 探测总数
        # 真实调用、清单核对、极小探测各算一次；清调用样本时一并重置。
        self._health = {}
        # (model, cid) -> deque[(ts, ok, latency)] 滑动窗口样本，供动态选路使用。
        # 只留最近 SAMPLE_TTL 秒，避免进程跑久了被早期慢样本钉死。
        self._samples = {}
        self._stop = threading.Event()
        self._thread = None
        self._running = False
        self._last_check = 0.0

    # ---------------------------------------------------------------- 生命周期

    def update_config(self, raw):
        with self._lock:
            self.cfg = normalize_config(raw)
            if not self.cfg["enabled"] and self._running:
                self._stop.set()
        return self.cfg

    def start(self):
        with self._lock:
            if not self.cfg["enabled"] or self._running:
                return False
            self._running = True
            self._stop.clear()
        # 先把已有统计（若有）判一遍，页面立刻能看到状态；真正的网络核对走定时线程。
        try:
            self.judge_all()
        except Exception:
            pass
        self._thread = threading.Thread(
            target=self._loop, name="llm-pool-model-health", daemon=True)
        self._thread.start()
        if self._log:
            self._log.info("模型可用性检测已启动：间隔 %ss，清单核对=%s，极小探测=%s",
                           self.cfg["interval"], self.cfg["catalog_check"],
                           self.cfg["probe"]["enabled"])
        return True

    def stop(self):
        with self._lock:
            if not self._running:
                return
            self._running = False
            self._stop.set()
        t = self._thread
        if t and t is not threading.current_thread():
            t.join(timeout=2.0)

    def _loop(self):
        # 后台先跑一轮清单核对（不花 token，极小探测默认关闭），让健康度指标
        # 服务起来就有数；在线程里执行，不阻塞 uvicorn 就绪。
        try:
            self.check_all()
        except Exception as e:  # noqa: BLE001 后台线程绝不能崩掉
            if self._log:
                self._log.warning("模型可用性首轮检测异常：%r", e)
        while not self._stop.wait(self.cfg["interval"]):
            try:
                self.check_all()
            except Exception as e:  # noqa: BLE001 后台线程绝不能崩掉
                if self._log:
                    self._log.warning("模型可用性检测异常：%r", e)

    # ---------------------------------------------------------------- 真实调用统计

    def _bump_health_locked(self, model, cid, ok, latency=0.0, error=""):
        """累计一次健康探测。调用方必须持有 self._lock。

        latency 只对真实调用 / 极小探测有意义；清单核对传 0，不参与耗时窗口。
        额度耗尽（如 MiniMax 每 5 小时限额）不是模型不健康：既不计入健康度
        分子分母，也不进滑动窗口，避免额度恢复后历史失败永久拖低评分。
        """
        if not ok and (is_quota_exhausted(error) or is_model_offline(error)):
            return
        key = (model, cid)
        h = self._health.setdefault(key, {"ok": 0, "total": 0})
        h["total"] += 1
        if ok:
            h["ok"] += 1
        now = time.time()
        samples = self._samples.setdefault(key, collections.deque(maxlen=SAMPLE_MAX))
        while samples and now - samples[0][0] > SAMPLE_TTL:
            samples.popleft()
        samples.append((now, bool(ok), round(float(latency or 0), 3)))

    def record_call(self, model, cid, ok, error="", latency=0.0):
        """路由层喂入一次真实调用结果；source=none（无通道）不算模型样本。"""
        model = str(model or "").strip()
        cid = str(cid or "").strip()
        if not model or not cid or cid == "none":
            return
        key = (model, cid)
        with self._lock:
            s = self._calls.get(key)
            if s is None:
                s = {"ok": 0, "fail": 0, "quota_fail": 0, "offline_fail": 0,
                     "last_error": "", "last_latency": 0.0,
                     "latency_sum": 0.0, "latency_n": 0,
                     "last_call_at": 0.0, "offline_at": 0.0,
                     "quota_active": False, "offline_active": False}
                self._calls[key] = s
            now = time.time()
            s["last_call_at"] = now
            quota = (not ok) and is_quota_exhausted(error)
            offline = (not ok) and not quota and is_model_offline(error)
            if ok:
                s["ok"] += 1
            elif offline:
                # 模型未就绪：单独计数，不进 fail / 成功率和健康度分母，
                # 避免模型加载完成后被历史离线失败永久拖低评分。
                s["offline_fail"] = int(s.get("offline_fail") or 0) + 1
                s["last_error"] = str(error or "")[:200]
                s["offline_active"] = True
                s["offline_at"] = now
                s["quota_active"] = False
            elif quota:
                # 额度耗尽不是模型失败：单独计数，不进 fail / 成功率分母。
                s["quota_fail"] = int(s.get("quota_fail") or 0) + 1
                s["last_error"] = str(error or "")[:200]
                s["quota_active"] = True   # 最近一次结果是额度失败
                s["quota_at"] = time.time()
            else:
                s["fail"] += 1
                s["last_error"] = str(error or "")[:200]
                s["quota_active"] = False
            if ok:
                # 下一次成功即解除额度与离线标注（模型已加载完成）。
                s["quota_active"] = False
                s["offline_active"] = False
            lat = round(float(latency or 0), 3)
            s["last_latency"] = lat
            # 响应快慢按真实调用的平均耗时算；失败样本也计入（超时/报错就是慢）。
            # 没有耗时的数据（如 source=none 被挡在外面）不进平均。
            if lat > 0:
                s["latency_sum"] = round(float(s.get("latency_sum") or 0) + lat, 3)
                s["latency_n"] = int(s.get("latency_n") or 0) + 1
            self._bump_health_locked(model, cid, bool(ok), lat, error=error)
            self._states[key] = self._judge_locked(key)

    # ---------------------------------------------------------------- 检测

    def check_all(self, models=None, force=False):
        """跑一轮清单核对 + 可选极小探测，返回全部状态快照。

        force=True（手工检测）忽略探测冷却，强制重发极小 chat。
        安静时段整轮跳过：不发请求、不改状态、不累计任何统计。
        """
        if self._is_quiet():
            rows = self.snapshot()
            return ([r for r in rows if r.get("model") in set(models or [])]
                    if models else rows)
        pool = self._get_pool()
        if pool is None:
            return {}
        wanted = set(models or []) if models else None
        targets = []
        seen = set()

        def add_target(mid, providers):
            mid = str(mid)
            if wanted and mid not in wanted:
                return
            for cid in (providers or []):
                key = (mid, str(cid))
                if key in seen:
                    continue
                seen.add(key)
                targets.append(key)

        for mid, item in (pool.model_pool or {}).items():
            if isinstance(item, dict):
                add_target(mid, item.get("providers"))
        # 虚拟池候选（如 coding-plan 的 MiniMax-M4）可能不在 auto-router 池里，
        # 只扫 model_pool 会让它们永远停在「未检测 / 模型可用 --」。
        for vr in pool.virtual_routers():
            for mid, providers in vr._candidate_specs():
                add_target(mid, providers)
        if not targets:
            return {}

        cfg = self.cfg
        if cfg["catalog_check"]:
            channels = {str(c.get("id")): c
                        for c in (self._get_config() or {}).get("channels") or []
                        if isinstance(c, dict) and c.get("id")}
            for model, cid in targets:
                ch = channels.get(cid)
                if not ch:
                    continue
                info = self._check_catalog_one(model, cid, ch)
                with self._lock:
                    self._catalog[(model, cid)] = info
                    self._bump_health_locked(model, cid, bool(info.get("present")))

        if cfg["probe"]["enabled"]:
            probe_ttl = max(int(cfg["interval"]), 300)
            for model, cid in targets:
                a = pool.by_id(cid)
                if a is None or a.kind == "web":
                    continue  # 网页桥接有风控，绝不主动打 chat
                with self._lock:
                    cat = self._catalog.get((model, cid)) or {}
                    if cat.get("authoritative") and not cat.get("present"):
                        continue  # 权威清单已下架，不用再花 token 探
                    calls = self._calls.get((model, cid)) or {}
                    recent = (model, cid) in self._calls and (
                        time.time() - float(calls.get("last_call_at") or 0) < CALL_FRESH_TTL)
                    # force（手工检测）必须真的强制：绕过「新鲜调用屏蔽」与冷却，
                    # 否则手工点「立即检测」对活跃模型根本不发探测，只是回显缓存。
                    if not force and recent and not calls.get("quota_active") \
                            and not calls.get("offline_active"):
                        continue  # 后台轮询：新鲜的真实调用比极小探测更可信
                    # 真实调用过期后重新探测：模型可能在最后一次调用之后才离线；
                    # 额度/离线标注期间也允许探测复核，证明它已恢复。
                    prev = self._probe.get((model, cid)) or {}
                    if not force and time.time() - float(prev.get("checked_at") or 0) < probe_ttl:
                        continue  # 后台轮询冷却，避免每轮都花钱
                self._probe_one(pool, a, model, cid)

        self.judge_all()
        self._last_check = time.time()
        return self.snapshot()

    def _check_catalog_one(self, model, cid, ch):
        """拉一次上游清单。只有 source=upstream 的结果算权威。"""
        try:
            # 传运行中的适配器：zhanlu / zhanlu_kilo 会并入官方元数据发现的新模型，
            # 否则池里刚上线、未写进静态表的模型会被记成「清单中不存在」。
            adapter = None
            try:
                p = self._get_pool()
                adapter = p.by_id(cid) if p is not None else None
            except Exception:  # noqa: BLE001
                adapter = None
            try:
                r = probe_channel(ch, adapter=adapter, fetch_meta=False) or {}
            except TypeError:
                # 旧签名探测函数 / 测试替身（只收 ch）回退单参调用。
                r = probe_channel(ch) or {}
            rows = [m for m in (r.get("models") or []) if isinstance(m, dict)]
            ids = {str(m.get("id")) for m in rows if m.get("id")}
            authoritative = bool(rows) and all(
                m.get("source") == "upstream" for m in rows)
            return {
                "present": model in ids,
                "authoritative": authoritative,
                "source": (rows[0].get("source") if rows else ""),
                "count": len(ids),
                "error": str(r.get("error") or "")[:200],
                "checked_at": time.time(),
            }
        except Exception as e:  # noqa: BLE001
            return {"present": False, "authoritative": False, "source": "",
                    "count": 0, "error": "核对异常：%r" % e, "checked_at": time.time()}

    def _probe_one(self, pool, adapter, model, cid):
        """极小探测：max_tokens 很小，只对无清单也无样本的通道发一次。"""
        pc = self.cfg["probe"]
        body = {
            "model": model,
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": int(pc["max_tokens"]),
            "stream": False,
        }
        t0 = time.time()
        try:
            adapter.chat(body, stream=False)
            info = {"ok": True, "detail": "极小探测成功", "checked_at": time.time(),
                    "latency": round(time.time() - t0, 3)}
        except Exception as e:  # noqa: BLE001
            info = {"ok": False, "detail": str(e)[:200], "checked_at": time.time(),
                    "latency": None}
        with self._lock:
            self._probe[(model, cid)] = info
            if info["ok"]:
                # 探测成功即证明额度/离线已恢复，无需等下一条真实调用解除标注。
                calls = self._calls.get((model, cid))
                if calls is not None:
                    calls["quota_active"] = False
                    calls["offline_active"] = False
            elif is_model_offline(info.get("detail")):
                # 探测也报未就绪：同步标注，避免被历史成功率判成正常。
                calls = self._calls.get((model, cid))
                if calls is not None:
                    calls["offline_active"] = True
                    calls["offline_at"] = time.time()
                    calls["last_error"] = info["detail"][:200]
                    calls["offline_fail"] = int(calls.get("offline_fail") or 0) + 1
            else:
                calls = self._calls.get((model, cid))
                if calls is not None:
                    calls["offline_active"] = False
            self._bump_health_locked(model, cid, bool(info["ok"]),
                                     info.get("latency") or 0,
                                     error=info.get("detail", ""))
            self._states[(model, cid)] = self._judge_locked((model, cid))
        if self._log and not info["ok"]:
            self._log.info("模型 %s@%s 极小探测失败：%s", model, cid, info["detail"])

    # ---------------------------------------------------------------- 判定

    def _judge_locked(self, key):
        """综合清单、成功率、探测，给出单一状态。调用方必须持有 self._lock。"""
        cfg = self.cfg
        cat = self._catalog.get(key)
        calls = self._calls.get(key) or {"ok": 0, "fail": 0}
        # 极小探测关闭时，旧探测结果只展示、不参与判定
        raw_probe = self._probe.get(key)
        probe = raw_probe if cfg.get("probe", {}).get("enabled") else None
        model, cid = key
        n = int(calls.get("ok", 0)) + int(calls.get("fail", 0))
        rate = (float(calls["ok"]) / n) if n else None
        quota_n = int(calls.get("quota_fail") or 0)
        now = time.time()
        # check_all 对「有新鲜真实调用」的通道直接跳过探测（真实调用更可信），
        # 判定必须同口径：新鲜真实调用存在时，此前那次探测结论不再参与判定。
        # 否则探测报一次 2056 后，后续真实调用全成功也压不过它，而探测又被
        # 跳过无法复核，状态卡在 quota_exhausted 直到 TTL 到期。
        fresh_call = bool(calls.get("last_call_at")) and (
            now - float(calls.get("last_call_at") or 0) < CALL_FRESH_TTL)
        # 额度证据必须新鲜：旧探测/旧标注不能永久把状态钉在额度耗尽上。
        quota_probe = bool(probe and not probe.get("ok") and not fresh_call
                           and is_quota_exhausted(probe.get("detail"))
                           and now - float(probe.get("checked_at") or 0) <= QUOTA_STATE_TTL)
        quota_active = bool(calls.get("quota_active")) and (
            now - float(calls.get("quota_at") or 0) <= QUOTA_STATE_TTL)
        offline_probe = bool(probe and not probe.get("ok") and not fresh_call
                             and is_model_offline(probe.get("detail"))
                             and now - float(probe.get("checked_at") or 0) <= OFFLINE_STATE_TTL)
        offline_active = bool(calls.get("offline_active")) and (
            now - float(calls.get("offline_at") or 0) <= OFFLINE_STATE_TTL)

        # 模型未就绪必须压过历史成功率：4 次成功 + 1 次 not ready 仍然是
        # 当前不可用，不能因为「成功率 75%」被判成正常。TTL 到期自动失效。
        if offline_probe or offline_active:
            detail = (probe or {}).get("detail") or (calls.get("last_error") or "模型未就绪")
            state, reason = "offline", str(detail)[:200]
        # 额度耗尽既不是模型坏，也不是网络故障：单独标注，选路仍避开它，
        # 但不进健康度 / 成功率统计，额度恢复后无需重置即可回到正常评分。
        elif quota_probe or quota_active:
            # 额度恢复后下一次成功会清掉 quota_active，状态自然回到正常。
            detail = (probe or {}).get("detail") or (calls.get("last_error") or "额度已用尽")
            state, reason = "quota_exhausted", str(detail)[:200]
        elif cat and cat.get("authoritative") and not cat.get("present"):
            state, reason = "missing", "上游 /models 清单中已无此模型"
        elif n >= int(cfg["min_calls"]) and rate is not None \
                and rate < float(cfg["min_success_rate"]):
            state, reason = "failing", "近 %d 次调用成功率 %.0f%%" % (n, rate * 100)
        elif n and rate is not None:
            state, reason = "ok", "真实调用成功率 %.0f%%（%d 次）" % (rate * 100, n)
        elif probe and not probe.get("ok"):
            state, reason = "probe_failed", probe.get("detail") or "极小探测失败"
        elif cat and cat.get("present"):
            state, reason = "ok", "清单中存在（%s）" % (cat.get("source") or "清单")
        elif probe and probe.get("ok"):
            state, reason = "ok", probe.get("detail") or "极小探测成功"
        else:
            state, reason = "unverified", "暂无权威清单或调用样本"

        # 响应耗时：真实调用平均优先；只有没样本且开启探测时才退化为探测耗时。
        # 供管理页「响应快优先」排序使用，没有数据就是 None（排末尾）。
        latency, latency_source = None, None
        if calls.get("latency_n"):
            latency = round(float(calls.get("latency_sum") or 0)
                            / int(calls["latency_n"]), 3)
            latency_source = "real"
        elif probe and probe.get("ok") and probe.get("latency") is not None:
            latency = max(round(float(probe["latency"]), 3), 0.0)
            latency_source = "probe"

        h = self._health.get(key) or {"ok": 0, "total": 0}
        health_total, health_ok = int(h["total"]), int(h["ok"])
        return {
            "model": model, "cid": cid, "state": state, "reason": reason,
            "calls": n, "ok": int(calls.get("ok", 0)), "fail": int(calls.get("fail", 0)),
            "quota_fail": quota_n, "offline_fail": int(calls.get("offline_fail") or 0),
            "success_rate": round(rate * 100, 1) if rate is not None else None,
            "health_rate": round(health_ok / health_total * 100, 1) if health_total else None,
            "health_ok": health_ok, "health_total": health_total,
            "latency": latency, "latency_source": latency_source,
            "catalog": dict(cat) if cat else None,
            "probe": dict(raw_probe) if raw_probe else None,
        }

    def judge_all(self):
        """不联网，仅按现有证据重判全部状态（配置变更后也要重判）。"""
        with self._lock:
            keys = set(self._calls) | set(self._catalog) | set(self._probe)
            for key in keys:
                self._states[key] = self._judge_locked(key)
            return {k: dict(v) for k, v in self._states.items()}

    # ---------------------------------------------------------------- 查询

    def state_for(self, model, cid):
        key = (str(model or "").strip(), str(cid or "").strip())
        with self._lock:
            s = self._states.get(key)
            return dict(s) if s else {
                "model": key[0], "cid": key[1], "state": "unverified",
                "reason": "尚未检测", "calls": 0, "ok": 0, "fail": 0,
                "quota_fail": 0, "offline_fail": 0,
                "success_rate": None, "health_rate": None,
                "health_ok": 0, "health_total": 0,
                "latency": None, "latency_source": None,
                "catalog": None, "probe": None,
            }

    def window_stats(self, model, cid, window=1800):
        """滑动窗口统计，供动态选路使用。

        返回 {ok, total, rate(0~1 或 None), latency(秒 或 None)}。
        window 秒内的真实调用 / 清单核对 / 极小探测各算一次；
        latency 只取窗口内带耗时样本的均值，无耗时样本返回 None。
        """
        key = (str(model or "").strip(), str(cid or "").strip())
        cutoff = time.time() - max(1, int(window))
        with self._lock:
            rows = [s for s in (self._samples.get(key) or ()) if s[0] >= cutoff]
        total = len(rows)
        ok = sum(1 for _, good, _ in rows if good)
        lats = [lat for _, _, lat in rows if lat > 0]
        rate = (ok / total) if total else None
        return {
            "ok": ok, "total": total, "rate": rate,
            "latency": round(sum(lats) / len(lats), 3) if lats else None,
            "latency_n": len(lats),
        }

    def is_model_usable(self, model, cid):
        """池子选路用：清单确认下架默认拦截；成功率低默认只告警。"""
        if not self.cfg.get("enabled", True):
            return True
        state = self.state_for(model, cid).get("state")
        # 模型未就绪是硬不可用（本地权重还没加载完），选它必然失败。
        if state == "offline":
            return False
        if state == "missing" and self.cfg.get("auto_disable_missing", True):
            return False
        if state == "failing" and self.cfg.get("auto_disable_failing", False):
            return False
        # 用户主动开启极小探测时，探失败即视为不可用——否则会出现
        # 「清单在 / 探测失败 / 状态却正常」这种能看不能用的假阳性。
        if state == "probe_failed" and self.cfg.get("probe", {}).get("enabled"):
            return False
        return True

    def snapshot(self, model=None):
        with self._lock:
            rows = [dict(v) for k, v in self._states.items()
                    if model is None or k[0] == str(model)]
        return sorted(rows, key=lambda r: (r.get("model", ""), r.get("cid", "")))

    def by_model(self, model):
        return self.snapshot(model=model)

    def reset_all(self):
        """一键重置：调用样本、健康度、清单与探测结论全清，状态回到未验证。"""
        with self._lock:
            self._calls.clear()
            self._health.clear()
            self._samples.clear()
            self._catalog.clear()
            self._probe.clear()
            self._states.clear()
            self._last_check = 0.0

    def reset_calls(self):
        """手动清空成功率样本（不改变清单/探测结论）。"""
        with self._lock:
            keys = list(self._states)
            self._calls.clear()
            self._health.clear()
            self._samples.clear()
            for key in keys:
                self._states[key] = self._judge_locked(key)

    def describe(self):
        with self._lock:
            counts = {}
            for s in self._states.values():
                counts[s["state"]] = counts.get(s["state"], 0) + 1
            return {
                "config": dict(self.cfg),
                "running": self._running,
                "tracked": len(self._states),
                "states": counts,
                "last_check": self._last_check,
            }
