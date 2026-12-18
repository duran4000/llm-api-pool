"""动态选路排序（内存计算，不写模型顺序）
======================================
手工资源池顺序是底座；开启动态排序后，运行时按四层字典序重排候选，
管理页看到的是同一函数算出的运行时视图，真实选路用的也是它。关掉即回到手工顺序。

五层字典序（不加权求和，避免权重难调、结果难解释）：
  1. 硬门槛：熔断/不可达/清单下架/持续失败 → 沉底；
  2. 模态匹配：只有请求真的带图/音/视频时，才把覆盖该模态的模型提前；
  3. 优先模型：preferred_models 里的（模型 或 模型@供应商）直接提前，
     不再比健康度和速度——买了套餐要优先用完的场景；
  4. 质量档：滑动窗口健康度 95%/70% 切三档，无样本进「观察档」；
  5. 速度档：以池内最快为基准，领先不足 20% 视为同档，同档保持手工顺序。

稳定机制：指标取最近 window_minutes 分钟滑动窗口；速度档带 20% 滞回；
重排冷却 rebalance_cooldown 秒（≥ 检测周期）且候选集合不变时冻结；
安静时段冻结排序；观察档每 observation_every 次请求轮转一次，给冷启动模型机会。

会话亲和在 build_chain 里先于动态排序生效，钉住的供应商不会被挤走。

配置段（config.dynamic_sort）：
  enabled              bool    默认 False
  window_minutes       int     滑动窗口分钟数，默认 30
  health_high/low      float   质量档阈值（百分比），默认 95 / 70
  lead_ratio           float   速度档滞回比例，默认 0.2
  rebalance_cooldown   int     重排冷却秒，默认 300
  observation_every    int     观察档轮转请求数，默认 5
  quiet_freeze         bool    安静时段冻结排序，默认 True
  preferred_models     list    优先模型 ["模型"] 或 ["模型@供应商"]，默认 []
                               只越过健康度/速度比较；硬门槛与模态不匹配仍会挡住。
                               独立于 enabled：关闭动态排序也生效（手工序内提前）。
"""
import threading
import time

DEFAULT_CONFIG = {
    "enabled": False,
    "window_minutes": 30,
    "health_high": 95.0,
    "health_low": 70.0,
    "lead_ratio": 0.2,
    "rebalance_cooldown": 300,
    "observation_every": 5,
    "quiet_freeze": True,
    "preferred_models": [],
}

# 这些模型级状态属于硬门槛，无论分数多高都沉底。
SINK_STATES = ("missing", "failing", "probe_failed", "quota_exhausted", "offline")
STATE_LABEL = {"missing": "清单已下架", "failing": "持续失败",
               "probe_failed": "极小探测失败", "quota_exhausted": "额度已用尽",
               "offline": "模型未就绪"}
MODALITY_LABEL = {"image": "图形", "audio": "音频", "video": "视频"}


def _fmt_latency(v):
    return ("%.3fs" % float(v)) if v is not None else "无样本"


def _fmt_health(v):
    return ("%.1f%%" % float(v)) if v is not None else "无样本"


def _norm_preferred(raw):
    """优先模型白名单：接受列表或逗号串，去重，保留 模型 / 模型@供应商 两种写法。"""
    if isinstance(raw, str):
        raw = raw.replace("，", ",").split(",")
    if not isinstance(raw, (list, tuple)):
        return []
    out, seen = [], set()
    for item in raw:
        s = str(item or "").strip()
        if not s:
            continue
        low = s.lower()
        if low in seen:
            continue
        seen.add(low)
        out.append(s)
    return out


def normalize_preferred(raw):
    """公开别名：配置校验与虚拟池共用同一套优先名单归一化口径。"""
    return _norm_preferred(raw)


def is_preferred(model, cid="", cfg=None):
    """是否命中优先名单。带 @供应商 的只认那一对；不带 @ 的认所有供应商。"""
    wanted = _norm_preferred((cfg or {}).get("preferred_models"))
    if not wanted:
        return False
    m = str(model or "").strip().lower()
    c = str(cid or "").strip().lower()
    for raw in wanted:
        s = raw.lower()
        if "@" in s:
            pm, pc = s.rsplit("@", 1)
            if pm == m and (not c or pc == c):
                return True
        elif s == m:
            return True
    return False


def preferred_rank(model, cid="", cfg=None):
    """组合在优先名单里的位次（从 0 起），不在名单返回 None。

    is_preferred 只回答「在不在」，让位还需要「谁更靠前」：名单里 M3 排第 1、
    auto 排第 4，钉住 auto 时 M3 恢复必须能让位。带 @供应商 的精确匹配那一对，
    不带 @ 的认该模型所有供应商。
    """
    wanted = _norm_preferred((cfg or {}).get("preferred_models"))
    if not wanted:
        return None
    m = str(model or "").strip().lower()
    c = str(cid or "").strip().lower()
    for i, raw in enumerate(wanted):
        s = raw.lower()
        if "@" in s:
            pm, pc = s.rsplit("@", 1)
            if pm == m and (not c or pc == c):
                return i
        elif s == m:
            return i
    return None


def preferred_pairs_first(pairs, cfg=None):
    """稳定地把优先 (模型, adapter) 对提到前面，供非动态路径共用。

    名单内按位次排：第 1 优先压过第 2 优先，而不是只把「在名单里的」整组提前。
    """
    items = list(pairs or [])
    hit = [p for p in items
           if is_preferred(p[0], getattr(p[1], "cid", ""), cfg)]
    if not hit:
        return items
    hit.sort(key=lambda p: (
        preferred_rank(p[0], getattr(p[1], "cid", ""), cfg),
        int(getattr(p[1], "priority", 0) or 0)))
    keys = {id(p) for p in hit}
    return hit + [p for p in items if id(p) not in keys]


def explain_rank(ordered, info, limit=8):
    """给每个未中选的候选写一句「为什么没用它」。

    按四层字典序找它与队首第一个不同的档位：那是决定胜负的一层。
    只重排不淘汰，所以这些候选不在 _entries() 的 skips 里——必须单独记录，
    否则「有图形能力却没被选中」在最近请求里完全看不出原因。
    """
    tiers = info.get("tiers") or {}
    preferred = _norm_preferred(info.get("preferred"))
    items = list(ordered or [])
    if len(items) <= 1:
        return []
    wk = entry_key(items[0])
    wt = tiers.get(wk) or {}
    out = []
    for e in items[1:]:
        key = entry_key(e)
        t = tiers.get(key) or {}
        label = "%s@%s" % (e.get("model", ""), e.get("cid", ""))
        diff = [(layer, t.get(layer, 0), wt.get(layer, 0))
                for layer in ("hard", "match", "prefer", "quality", "speed")
                if t.get(layer, 0) != wt.get(layer, 0)]
        if not diff:
            reason = "手工顺序靠后（#%s vs #%s）" % (
                e.get("index", "?"), items[0].get("index", "?"))
        else:
            layer, ev, wv = diff[0]
            if ev < wv:
                # 观察档轮转/亲和让位：它在决胜层其实更优，只是被让位规则挪后。
                reason = "观察档轮转让位"
            elif layer == "hard":
                reason = "硬门槛沉底（%s）" % (
                    STATE_LABEL.get(e.get("state") or "", e.get("state") or "不可用"))
            elif layer == "match":
                missing = sorted(set(e.get("needed") or ()) - set(e.get("caps") or ()))
                if missing:
                    reason = "模态不匹配（缺%s）" % "/".join(
                        MODALITY_LABEL.get(x, x) for x in missing)
                elif e.get("data_uri") and not e.get("data_uri_ok"):
                    reason = "模态不匹配（不收内联图片）"
                else:
                    reason = "模态不匹配"
            elif layer == "prefer":
                # 都在名单里但位次不同：说清谁第几，别笼统写「非优先模型」。
                # 不在名单的取值为 len(preferred)，据此区分两种情况。
                if wv < len(preferred) and ev < len(preferred):
                    reason = "优先位次靠后（第%d vs 第%d）" % (ev + 1, wv + 1)
                else:
                    reason = "非优先模型（优先：%s）" % (
                        "/".join(preferred[:3]) if preferred else "已配置名单")
            elif layer == "quality":
                reason = "健康度档落后（%s vs %s）" % (
                    _fmt_health(e.get("health")), _fmt_health(items[0].get("health")))
            else:
                reason = "速度档落后（%s vs 最快 %s）" % (
                    _fmt_latency(e.get("latency")),
                    _fmt_latency(info.get("best_latency")))
        out.append("%s：%s" % (label, reason))
        if len(out) >= limit:
            break
    return out


def normalize_config(raw):
    """把任意输入归一化为合法配置（与 config_editor 同口径）。"""
    if not isinstance(raw, dict):
        raw = {}
    d = dict(DEFAULT_CONFIG)

    def _bool(key):
        v = raw.get(key, d[key])
        if isinstance(v, bool):
            return v
        if isinstance(v, str):
            return v.strip().lower() in ("1", "true", "yes", "on", "y", "是")
        return d[key]

    def _num(key, lo, hi, integer=False):
        try:
            v = float(raw.get(key, d[key]))
        except (TypeError, ValueError):
            v = float(d[key])
        v = min(hi, max(lo, v))
        return int(v) if integer else round(v, 3)

    d["enabled"] = _bool("enabled")
    d["quiet_freeze"] = _bool("quiet_freeze")
    d["window_minutes"] = _num("window_minutes", 1, 720, integer=True)
    d["health_high"] = _num("health_high", 1, 100)
    d["health_low"] = _num("health_low", 0, 99)
    if d["health_low"] >= d["health_high"]:
        d["health_low"] = round(d["health_high"] - 1, 3)
    d["lead_ratio"] = _num("lead_ratio", 0.0, 2.0)
    d["rebalance_cooldown"] = _num("rebalance_cooldown", 0, 86400, integer=True)
    d["observation_every"] = _num("observation_every", 1, 1000, integer=True)
    d["preferred_models"] = _norm_preferred(raw.get("preferred_models"))
    return d


def entry_key(entry):
    return "%s|%s" % (entry.get("model", ""), entry.get("cid", ""))


def build_entry(pool, model, adapter, index, body=None):
    """从池子/健康模块取一次指标，供选路、管理页共用。

    返回纯数据 dict（adapter 对象放在 "_adapter" 里，仅供调用方取回）。
    """
    from auto_router import has_data_uri_image, request_modalities  # 延迟导入，避免循环

    messages = (body or {}).get("messages")
    needed = request_modalities(messages) - {"text"}
    data_uri = has_data_uri_image(messages)
    mh = getattr(pool, "model_health", None)
    cid = getattr(adapter, "cid", "") if adapter is not None else ""
    state, health, latency = "unverified", None, None
    if mh is not None:
        try:
            s = mh.state_for(model, cid)
            state = s.get("state") or "unverified"
            window = int(DEFAULT_CONFIG["window_minutes"] * 60)
            w = mh.window_stats(model, cid, window)
            rate = w.get("rate")
            health = round(rate * 100, 1) if rate is not None else None
            latency = w.get("latency")
        except Exception:  # noqa: BLE001 指标异常不能挡住选路
            pass
    caps = pool.model_capabilities(model)
    return {
        "model": model,
        "cid": cid,
        "index": int(index),
        "caps": set(caps),
        "needed": set(needed),
        "data_uri": bool(data_uri),
        "data_uri_ok": pool.model_supports_data_uri_image(model),
        "state": state,
        "health": health,
        "latency": latency,
        "usable": bool(pool.is_usable(adapter)) if adapter is not None else True,
        "_adapter": adapter,
    }


def _quality_tier(entry, cfg, previous=None):
    """质量档：0 高 / 1 中 / 2 低 / 3 观察（无样本）。阈值附近保留上一档，避免抖动。"""
    h = entry.get("health")
    if h is None:
        return 3
    high, low = float(cfg["health_high"]), float(cfg["health_low"])
    margin = max(1.0, high * 0.02)
    if previous == 0 and h >= high - margin:
        return 0
    if previous == 1 and low - margin <= h < high + margin:
        return 1
    if previous == 2 and h < low + margin:
        return 2
    if h >= high:
        return 0
    if h >= low:
        return 1
    return 2


def _speed_tier(latency, best, lead):
    """速度档：0 快 / 1 中 / 2 慢 / 3 无样本。20% 内的差异同档（滞回）。"""
    if latency is None or best is None or best <= 0:
        return 3
    ratio = float(latency) / float(best)
    if ratio <= 1 + lead:
        return 0
    if ratio <= 1 + 2 * lead:
        return 1
    return 2


def rank_entries(entries, cfg=None, previous=None, rotation=0):
    """纯函数排序。entries 见 build_entry()；previous 是上轮 key -> tiers 字典。

    返回 (ordered_entries, info)；info 带每项的档位，供最近请求/管理页解释。
    """
    cfg = normalize_config(cfg)
    items = list(entries or [])
    if len(items) <= 1:
        return items, {"tiers": {}}

    previous = previous or {}
    best = None
    for e in items:
        lat = e.get("latency")
        if lat is not None and lat > 0 and (best is None or lat < best):
            best = float(lat)

    tiers = {}
    prefer_n = len(_norm_preferred(cfg.get("preferred_models")))
    for e in items:
        key = entry_key(e)
        needed = set(e.get("needed") or ())
        matched = (not needed or needed <= set(e.get("caps") or ())) and (
            not (e.get("data_uri") and "image" in needed) or e.get("data_uri_ok", True))
        hard = 0 if (e.get("usable", True) and e.get("state") not in SINK_STATES) else 1
        # 位次参与比较：名单第 1 压过第 2；不在名单的排在所有优先模型之后。
        # 早先用布尔 is_preferred，两个都在名单时打平、退回比健康度，
        # 导致「M3 排第一」形同虚设（2026-12-13）。
        pr = preferred_rank(e.get("model"), e.get("cid"), cfg)
        pref = pr if pr is not None else prefer_n
        prev = previous.get(key) or {}
        q = _quality_tier(e, cfg, prev.get("quality"))
        s = _speed_tier(e.get("latency"), best, float(cfg["lead_ratio"]))
        tiers[key] = {"hard": hard, "match": 0 if matched else 1,
                      "prefer": pref, "quality": q, "speed": s}

    ordered = sorted(items, key=lambda e: (
        tiers[entry_key(e)]["hard"],
        tiers[entry_key(e)]["match"],
        tiers[entry_key(e)]["prefer"],
        tiers[entry_key(e)]["quality"],
        tiers[entry_key(e)]["speed"],
        int(e.get("index") or 0),
    ))

    ordered = rotate_observation(ordered, tiers, rotation)
    obs_n = sum(1 for t in tiers.values() if t["quality"] == 3)
    explain_input = {"tiers": tiers, "best_latency": best,
                     "preferred": cfg.get("preferred_models")}
    return ordered, {"tiers": tiers, "best_latency": best,
                     "observation": obs_n, "preferred": cfg.get("preferred_models"),
                     "losses": explain_rank(ordered, explain_input)}


def rotate_observation(ordered, tiers, rotation):
    """观察档轮转：只在观察档内部挪动，不破坏四层分档。"""
    obs_pos = [i for i, e in enumerate(ordered)
               if tiers.get(entry_key(e), {}).get("quality") == 3]
    if len(obs_pos) > 1:
        group = [ordered[i] for i in obs_pos]
        off = int(rotation) % len(group)
        group = group[off:] + group[:off]
        for pos, e in zip(obs_pos, group):
            ordered[pos] = e
    return ordered


class DynamicRanker:
    """带冷却/冻结/轮转状态的排序器；配置现读，热重载不用重建。"""

    def __init__(self, config=None, get_config=None, is_quiet=None):
        self.cfg = normalize_config(config)
        self._get_config = get_config or (lambda: {})
        self._is_quiet = is_quiet or (lambda: False)
        self._lock = threading.RLock()
        # 状态按 scope 隔离：auto-router 的候选集和普通模型多供应商的候选集
        # 不能共用冷却，否则每次请求签名都变，冷却永远不生效。
        self._scopes = {}

    @staticmethod
    def _new_scope():
        return {"order": [], "tiers": {}, "losses": [], "preferred": None,
                "at": 0.0, "tick": 0}

    def _scope(self, name):
        return self._scopes.setdefault(str(name or "default"), self._new_scope())

    def bind(self, get_config=None, is_quiet=None):
        """绑定现读配置的回调（app 启动时调用，热重载无需重建实例）。"""
        if get_config is not None:
            self._get_config = get_config
        if is_quiet is not None:
            self._is_quiet = is_quiet
        return self

    @property
    def enabled(self):
        try:
            cfg = normalize_config((self._get_config() or {}).get("dynamic_sort"))
        except Exception:  # noqa: BLE001
            cfg = self.cfg
        return cfg["enabled"]

    def current_config(self):
        try:
            return normalize_config((self._get_config() or {}).get("dynamic_sort"))
        except Exception:  # noqa: BLE001
            return dict(self.cfg)

    def update_config(self, raw):
        with self._lock:
            self.cfg = normalize_config(raw)
        return self.cfg

    @staticmethod
    def _signature(entries):
        # 候选集合的身份，与顺序无关：重排后的顺序也是同一组候选，
        # 用 tuple 会让每次重排都改变签名，冷却永远命中不了。
        return frozenset(entry_key(e) for e in entries)

    @staticmethod
    def _reuse_order(entries, order):
        rank = {key: i for i, key in enumerate(order)}
        return sorted(entries, key=lambda e: (
            rank.get(entry_key(e), len(rank) + int(e.get("index") or 0)),
            int(e.get("index") or 0)))

    def rank(self, entries, now=None, force=False, scope="", config_override=None):
        """给真实选路用：冷却/安静时段内沿用上轮顺序，不重算指标。

        force=True 用于 auto_router.strategy="dynamic"：即使总开关没开也按动态排。
        scope 隔离不同候选集合（虚拟 auto / 某个具体模型 / 管理页预览）。
        config_override 让每个虚拟池注入自己的优先名单（其余层数仍用全局配置）。
        """
        items = list(entries or [])
        cfg = self.current_config()
        if config_override is not None:
            cfg = dict(cfg)
            if "preferred_models" in config_override:
                cfg["preferred_models"] = list(config_override["preferred_models"] or [])
        if (not cfg["enabled"] and not force) or len(items) <= 1:
            return items, {"dynamic": {"enabled": False, "order": "manual"}}
        now = time.time() if now is None else float(now)
        with self._lock:
            st = self._scope(scope)
            st["tick"] += 1
            sig = self._signature(items)
            frozen = ""
            if cfg["quiet_freeze"] and self._is_quiet():
                frozen = "quiet"
            elif (sig == frozenset(st["order"])
                  and now - st["at"] < float(cfg["rebalance_cooldown"])
                  # 优先名单改了必须立刻重排，不能被旧冷却挡住。
                  and list(cfg["preferred_models"]) == list(st.get("preferred") or [])):
                frozen = "cooldown"

            if frozen:
                ordered = self._reuse_order(items, st["order"])
                # 冷却/安静时段也要给观察档轮转机会，否则冷启动模型要等冷却结束。
                rotation = st["tick"] // int(cfg["observation_every"])
                ordered = rotate_observation(ordered, st["tiers"], rotation)
                info = {"dynamic": {"enabled": True, "frozen": frozen,
                                    "order": "runtime", "scope": str(scope),
                                    "losses": list(st.get("losses") or [])}}
                return ordered, info

            rotation = st["tick"] // int(cfg["observation_every"])
            ordered, info = rank_entries(items, cfg, st["tiers"], rotation)
            st["order"] = [entry_key(e) for e in ordered]
            st["tiers"] = info.get("tiers") or {}
            st["losses"] = list(info.get("losses") or [])
            st["preferred"] = list(cfg["preferred_models"])
            st["at"] = now
            info["dynamic"] = {
                "enabled": True, "frozen": "", "order": "runtime",
                "scope": str(scope), "observation": info.get("observation", 0),
                "losses": list(st["losses"]),
            }
            return ordered, info

    def preview(self, entries, scope="admin"):
        """管理页运行时视图：同一排序函数，但不推进真实选路的冷却/轮转状态。"""
        items = list(entries or [])
        cfg = self.current_config()
        if not cfg["enabled"]:
            return items, {"dynamic": {"enabled": False, "order": "manual"}}
        with self._lock:
            st = self._scope(scope)
            rotation = (st["tick"] + 1) // int(cfg["observation_every"])
            ordered, info = rank_entries(items, cfg, st["tiers"], rotation)
        info["dynamic"] = {"enabled": True, "order": "runtime",
                           "scope": str(scope),
                           "observation": info.get("observation", 0)}
        return ordered, info

    def reset(self):
        """重置统计时一并清空排序冷却/轮转状态，下一轮按新指标重排。"""
        with self._lock:
            self._scopes.clear()

    def describe(self):
        cfg = self.current_config()
        with self._lock:
            return {
                "enabled": cfg["enabled"],
                "config": cfg,
                "scopes": {k: {"order": list(v["order"]), "ticks": v["tick"],
                               "last_rebalance": v["at"]}
                           for k, v in self._scopes.items()},
                "frozen": ("quiet" if cfg["quiet_freeze"] and self._is_quiet() else ""),
            }


# 全局单例：app.py 启动时挂上现读配置的回调；单测里直接用默认配置。
DYNAMIC_RANKER = DynamicRanker()
