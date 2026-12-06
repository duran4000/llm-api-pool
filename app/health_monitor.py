"""
供应商可达性监测（定时 + 手工触发）
==================================
被动熔断（pool._Breaker）只在真实请求失败后才动作；本模块补的是**主动探测**：
按配置间隔调用每个适配器的 health()（轻量 TCP / 端口检查，不打 chat 接口），
连续失败 fail_threshold 次判定「不可达」，连续成功 ok_threshold 次才恢复。
迟滞设计避免网络抖动导致模型在 /v1/models 里反复上上下下。

语义：
  - 配置启用(enabled) 且 网络可达(非 down) 的供应商，其模型才对外可用。
  - auto_disable=false 时只记录不拦截，方便先观察再决定是否启用拦截。
  - 检测耗时(check_latency)会一并记录，作为「连接响应速度」的观测指标。
  - 累计可达性探测的存活/总数，输出 health_rate 百分比（与模型侧健康度同口径）。
  - 模型质量/生成速度仍由真实调用的 stats()（成功率、平均延迟）统计，
    本模块不主动打 chat 接口（会产生费用并可能触发风控）。

配置段（config.health_check）：
  enabled        bool    默认 True
  interval       int     检测间隔秒，最小 10，默认 60
  fail_threshold int     连续失败几次判定不可达，默认 2
  ok_threshold   int     连续成功几次恢复，默认 2
  auto_disable   bool    不可达时是否同步停用其下模型，默认 True
"""
import threading
import time

DEFAULT_CONFIG = {
    "enabled": True,
    "interval": 60,
    "fail_threshold": 2,
    "ok_threshold": 2,
    "auto_disable": True,
}


def normalize_config(raw):
    """把任意输入归一化为合法的 health_check 配置（与 config_editor 同口径）。"""
    if not isinstance(raw, dict):
        raw = {}
    def _int(key, default, minimum):
        try:
            v = int(raw.get(key, default))
        except (TypeError, ValueError):
            v = default
        return max(minimum, v)
    def _bool(key, default):
        v = raw.get(key, default)
        if isinstance(v, bool):
            return v
        if isinstance(v, str):
            return v.strip().lower() in ("1", "true", "yes", "on", "y", "是")
        return default
    return {
        "enabled": _bool("enabled", DEFAULT_CONFIG["enabled"]),
        "interval": _int("interval", DEFAULT_CONFIG["interval"], 10),
        "fail_threshold": _int("fail_threshold", DEFAULT_CONFIG["fail_threshold"], 1),
        "ok_threshold": _int("ok_threshold", DEFAULT_CONFIG["ok_threshold"], 1),
        "auto_disable": _bool("auto_disable", DEFAULT_CONFIG["auto_disable"]),
    }


class HealthMonitor:
    """供应商可达性监测器。线程安全；get_pool 回调保证热重载后仍指向新池子。"""

    def __init__(self, config=None, get_pool=None, log=None, is_quiet=None):
        self.cfg = normalize_config(config)
        self._get_pool = get_pool or (lambda: None)
        self._is_quiet = is_quiet or (lambda: False)
        self._log = log
        self._lock = threading.RLock()
        # cid -> {ok, down, detail, last_check, check_latency, fail_streak, ok_streak,
        #         probe_ok, probe_total}
        self._state = {}
        self._stop = threading.Event()
        self._thread = None
        self._running = False

    # ---------------------------------------------------------------- 配置/生命周期

    def update_config(self, raw):
        """热重载时更新参数；正在运行的线程下轮自然采用新间隔。"""
        with self._lock:
            old = self.cfg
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
        self._thread = threading.Thread(
            target=self._loop, name="llm-pool-health", daemon=True)
        self._thread.start()
        if self._log:
            self._log.info("供应商可达性监测已启动：间隔 %ss，连续失败 %s 次判定不可达",
                           self.cfg["interval"], self.cfg["fail_threshold"])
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
        # 启动后先跑一轮，之后按间隔；stop() 会立即唤醒等待。
        if not self._stop.is_set():
            try:
                self.check_all()
            except Exception as e:  # noqa: BLE001 监测线程绝不能崩掉
                if self._log:
                    self._log.warning("供应商健康检测异常：%r", e)
        while not self._stop.wait(self.cfg["interval"]):
            try:
                self.check_all()
            except Exception as e:  # noqa: BLE001 监测线程绝不能崩掉
                if self._log:
                    self._log.warning("供应商健康检测异常：%r", e)

    # ---------------------------------------------------------------- 检测

    def check_all(self, cids=None):
        """检测全部或指定供应商，返回 {cid: state_snapshot}。手工接口也走这里。

        安静时段整轮跳过：不发探测、不改状态、不累计健康度与探测耗时。
        """
        if self._is_quiet():
            snap = self.snapshot()
            return ({k: v for k, v in snap.items() if k in set(cids or [])}
                    if cids is not None else snap)
        pool = self._get_pool()
        if pool is None:
            return {}
        adapters = list(pool.adapters or [])
        if cids is not None:
            wanted = set(cids or [])
            adapters = [a for a in adapters if a.cid in wanted]
        out = {}
        for a in adapters:
            out[a.cid] = self.check_one(a, pool)
        return out

    def check_one(self, adapter, pool=None):
        """对单个供应商做一次检测，按迟滞规则更新状态并返回快照。"""
        pool = pool if pool is not None else self._get_pool()
        cid = adapter.cid
        t0 = time.time()
        try:
            result = adapter.health() or {}
            ok = bool(result.get("ok"))
            detail = str(result.get("detail") or "")
        except Exception as e:  # noqa: BLE001 health() 里网络库异常都算不可达
            ok, detail = False, "检测异常：%r" % e
        latency = round(time.time() - t0, 3)

        with self._lock:
            cfg = self.cfg
            s = self._state.get(cid)
            if s is None:
                s = {"ok": ok, "down": False, "detail": detail,
                     "last_check": 0.0, "check_latency": latency,
                     "fail_streak": 0, "ok_streak": 0,
                     "probe_ok": 0, "probe_total": 0}
                self._state[cid] = s
            s["probe_total"] = int(s.get("probe_total") or 0) + 1
            if ok:
                s["probe_ok"] = int(s.get("probe_ok") or 0) + 1
            was_down = s["down"]
            if ok:
                s["ok_streak"] += 1
                s["fail_streak"] = 0
                if s["ok_streak"] >= cfg["ok_threshold"]:
                    s["down"] = False
            else:
                s["fail_streak"] += 1
                s["ok_streak"] = 0
                if s["fail_streak"] >= cfg["fail_threshold"]:
                    s["down"] = True
            s["ok"] = ok
            s["detail"] = detail
            s["check_latency"] = latency
            s["last_check"] = time.time()
            snap = self._snapshot_state(s)

        recovered = was_down and not snap["down"]
        if recovered and pool is not None:
            # 网络恢复后清掉旧熔断，避免还要等 cooldown 才能用
            try:
                b = (pool._breakers or {}).get(cid)
                if b is not None:
                    b.record_success()
            except Exception:
                pass
        if self._log and snap["down"] != was_down:
            self._log.warning("供应商 %s 可达性变化：%s（%s）",
                              cid, "不可达，已停用其下模型" if snap["down"] else "已恢复",
                              detail)
        return snap

    # ---------------------------------------------------------------- 统计重置

    def reset_stats(self):
        """清累计探测次数与耗时；保留当前可达判定和迟滞计数，避免重置即误判。"""
        with self._lock:
            for s in self._state.values():
                s["probe_ok"] = 0
                s["probe_total"] = 0
                s["check_latency"] = None
                s["last_check"] = 0.0

    # ---------------------------------------------------------------- 查询

    @staticmethod
    def _snapshot_state(s):
        """快照带出健康度百分比；存活/总数本身也保留，便于核对分子分母。"""
        out = dict(s)
        total = int(s.get("probe_total") or 0)
        out["health_rate"] = (round(int(s.get("probe_ok") or 0) / total * 100, 1)
                              if total else None)
        return out

    def is_down(self, cid):
        """只读判定供应商是否处于「不可达」状态。"""
        with self._lock:
            s = self._state.get(cid)
            return bool(s and s["down"])

    def snapshot(self, cid=None):
        with self._lock:
            if cid is not None:
                s = self._state.get(cid)
                return self._snapshot_state(s) if s else None
            return {k: self._snapshot_state(v) for k, v in self._state.items()}

    def describe(self):
        with self._lock:
            return {
                "config": dict(self.cfg),
                "running": self._running,
                "monitored": len(self._state),
                "down": sorted(cid for cid, s in self._state.items() if s["down"]),
                "last_check": max((s["last_check"] for s in self._state.values()), default=0),
            }
