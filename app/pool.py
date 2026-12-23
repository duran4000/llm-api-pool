"""
通道池：优先级排序 + 熔断 + 降级
================================
- 按 priority 升序排列（1 最高）。
- 每个通道独立熔断器：连续失败 fail_threshold 次 -> open，冷却 cooldown 秒。
- 冷却后半开：允许 half_open_probes 个探针请求试探，成功即恢复。
- auto 模式：从优先级最高的可用通道发起；失败按错误分类决定是否切下一通道。
- 会话亲和：短时间窗口内同客户端+同模型钉在首选通道，避免多轮工具调用弹跳。
"""
import threading
import time

from base import (
    Adapter, UpstreamError,
    UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED, RISK_COOLDOWN, SOFT_ERROR, OK,
)
from common import estimate_tokens, SessionAffinity, affinity_key
from auto_router import AutoRouter
from dynamic_rank import DYNAMIC_RANKER, build_entry, preferred_pairs_first

OPEN = "open"
HALF_OPEN = "half_open"
CLOSED = "closed"


class _Breaker:
    """单通道熔断器。"""

    def __init__(self, fail_threshold=3, cooldown=300, half_open_probes=1):
        self.fail_threshold = max(1, int(fail_threshold))
        self.cooldown = max(5, int(cooldown))
        self.half_open_probes = max(1, int(half_open_probes))
        self.lock = threading.Lock()
        self.fails = 0
        self.open_until = 0.0
        self.state = CLOSED
        # 半开探针计数
        self.probes = 0

    def _roll_over_locked(self):
        """冷却到期的 OPEN 转 HALF_OPEN（不改探针计数）。调用方持锁。"""
        if self.state == OPEN and time.time() >= self.open_until:
            self.state = HALF_OPEN
            self.probes = 0

    def snapshot(self):
        with self.lock:
            self._roll_over_locked()
            return {
                "state": self.state,
                "fails": self.fails,
                "open_until": self.open_until,
            }

    def allow(self) -> bool:
        """当前是否允许请求（熔断 + 半开探针限额）。

        只有真正要发请求的路径才调它：每调一次消耗一个半开探针名额。
        """
        with self.lock:
            now = time.time()
            self._roll_over_locked()
            if self.state == CLOSED:
                return True
            if self.state == OPEN:
                return False
            # HALF_OPEN：只放行有限探针
            if self.probes < self.half_open_probes:
                self.probes += 1
                return True
            return False

    def peek(self) -> bool:
        """只读判断当前是否放行，不消耗半开探针名额（候选筛选 / 状态展示用）。

        冷却到期时顺手把 OPEN 转成 HALF_OPEN，否则管理页只看快照会一直显示
        「熔断中」，等到真正发请求才翻状态。
        """
        with self.lock:
            self._roll_over_locked()
            if self.state == CLOSED:
                return True
            if self.state == OPEN:
                return False
            return self.probes < self.half_open_probes

    def release_probe(self):
        """归还一个半开探针名额（请求没走到熔断判定时用）。

        场景：HALF_OPEN 只放行 half_open_probes 个探针；若该请求最终是
        请求本身的问题（4xx UPSTREAM_REJECTED）、软失败或客户端提前断开，
        record_failure 不会给熔断器记账——若不归还名额，probes 永远停在
        限额上，通道卡死在 HALF_OPEN：选路每次都被判「熔断中」，再也没有
        请求能来探活恢复。只减计数、不翻状态（CLOSED 无意义）。
        """
        with self.lock:
            if self.state == HALF_OPEN and self.probes > 0:
                self.probes -= 1

    def record_success(self):
        with self.lock:
            self.fails = 0
            self.probes = 0
            self.open_until = 0.0
            self.state = CLOSED

    def record_failure(self):
        with self.lock:
            self.fails += 1
            if self.fails >= self.fail_threshold:
                self.open_until = time.time() + self.cooldown
                self.state = OPEN


class ChannelPool:
    """通道集合：按优先级排序并提供统一入口。"""

    def __init__(self, adapters, fail_threshold=3, cooldown=300,
                 half_open_probes=1, affinity_window=15.0, prefer_official=False,
                 model_pool=None, auto_router_config=None, auto_pools_config=None,
                 health_monitor=None, model_health=None, dynamic_ranker=None,
                 same_channel_retries=1):
        # 按优先级升序
        self.adapters = sorted(adapters, key=lambda a: (a.priority, a.cid))
        # 资源池：模型 -> 提供者顺序（管理页拖动决定）。未在池中的模型沿用通道优先级。
        self.model_pool = {
            m.get("id"): m for m in (model_pool or [])
            if isinstance(m, dict) and m.get("id") and m.get("enabled", True)
        }
        # 虚拟地址池：内置 auto_router（老配置行为不变）+ 自定义 auto_pools。
        # 每个池都是一个独立对外模型 ID，候选与策略互不影响。
        self.auto_router = AutoRouter(self, auto_router_config)
        self.auto_pools = [AutoRouter(self, cfg)
                           for cfg in (auto_pools_config or [])
                           if isinstance(cfg, dict)]
        self.fail_threshold = fail_threshold
        self.cooldown = cooldown
        self.half_open_probes = half_open_probes
        self.prefer_official = prefer_official
        # 上游不可用错误在切换到下一候选前的同通道重试次数（默认 1 次）。
        try:
            self.same_channel_retries = max(0, min(5, int(same_channel_retries)))
        except (TypeError, ValueError):
            self.same_channel_retries = 1
        self._breakers = {a.cid: _Breaker(fail_threshold, cooldown, half_open_probes)
                          for a in self.adapters}
        self._affinity = SessionAffinity(affinity_window)
        self._lock = threading.Lock()
        # 主动可达性监测（可为 None：未启用/纯单测）。热重载后由 app 层重新挂上。
        self.health_monitor = health_monitor
        # 模型级可用性检测：清单下架 / 成功率过低可同步收窄对外模型面。
        self.model_health = model_health
        # 动态排序器（可为 None：单测未挂载）。热重载后由 app 层重新挂上。
        self.dynamic_ranker = dynamic_ranker

    # ---------------------------------------------------------------- 查询

    def by_id(self, cid):
        for a in self.adapters:
            if a.cid == cid:
                return a
        return None

    def virtual_routers(self):
        """全部启用的虚拟地址池（内置 auto_router 在前，自定义池按配置顺序）。"""
        out = [r for r in [self.auto_router] + list(self.auto_pools)
               if r.enabled]
        return out

    def virtual_router(self, model):
        """按对外模型 ID 找到对应虚拟池；非虚拟模型返回 None。"""
        for router in self.virtual_routers():
            if router.is_virtual(model):
                return router
        return None

    # ---- 供应商「对外可用」统一判据：配置启用 且 网络可达 ----

    def is_reachable(self, cid) -> bool:
        # 账号级风控冷却是硬状态，必须即时生效：不能等 health_monitor 的
        # 「连续失败 N 次 × 间隔」迟滞，否则重启后的探测窗口里会把已被禁言的
        # 供应商重新暴露到 /v1/models 并接受请求。
        a = self.by_id(cid)
        if a is not None:
            guard = getattr(a, "guard", None)
            if guard is not None and callable(getattr(guard, "in_cooldown", None)):
                if guard.in_cooldown():
                    return False
        m = self.health_monitor
        if m is None or not m.cfg.get("auto_disable", True):
            return True
        return not m.is_down(cid)

    def is_usable(self, adapter_or_cid) -> bool:
        a = adapter_or_cid
        if isinstance(a, str):
            a = self.by_id(a)
        return bool(a and a.enabled and self.is_reachable(a.cid))

    def is_model_usable(self, model, cid) -> bool:
        """供应商可用 + 模型级检测未判该模型下架/持续失败。"""
        mh = self.model_health
        if mh is None:
            return True
        return bool(mh.is_model_usable(model, cid))

    def _virtual_candidate_meta(self, model):
        """虚拟池候选里该模型的实测元数据（所有池取并集）。

        同一模型在资源池条目和多个虚拟池候选里各存一份展示元数据；
        旧页面保存时可能只刷新了其中一份。能力按并集（任一处测出就算），
        image_data_uri 取最保守值（任一处明确不支持就不算支持）。
        返回 (caps_set, data_uri_or_None)。
        """
        key = str(model or "").strip()
        caps, data_uri = set(), None
        routers = [getattr(self, "auto_router", None)]
        routers += list(getattr(self, "auto_pools", None) or [])
        for router in routers:
            if router is None:
                continue
            for cand in (getattr(router, "candidates", None) or []):
                if str(cand.get("model") or "").strip() != key:
                    continue
                c_caps = cand.get("capabilities")
                if isinstance(c_caps, (list, tuple, set)):
                    caps |= {str(c).strip().lower() for c in c_caps if str(c).strip()}
                if "image_data_uri" in cand:
                    ok = cand.get("image_data_uri") is not False
                    data_uri = ok if data_uri is None else (data_uri and ok)
        return caps, data_uri

    def model_capabilities(self, model):
        """资源池登记的能力集合，至少含 text；兼容旧 multimodal 布尔。

        同一模型在虚拟池候选里记录了实测能力时一并采纳（并集）：
        「这个模型支持图形」是全池共有的事实，不该因为资源池条目没刷新
        就把它从自动选路里当成纯文本跳过（2026-12-18 MiniMax-M4 缺图形）。
        """
        item = self.model_pool.get(str(model or "").strip()) or {}
        caps = item.get("capabilities")
        if isinstance(caps, list) and caps:
            merged = set(str(c).strip().lower() for c in caps)
        else:
            merged = {"text", "image"} if item.get("multimodal") is True else {"text"}
        extra, _ = self._virtual_candidate_meta(model)
        if extra:
            merged |= extra
        return merged

    def model_supports_data_uri_image(self, model):
        """该模型能否收内联 data URI 图片；缺省 True（兼容老配置）。

        资源池条目与虚拟池候选都记了该值时取保守口径：任一处说不收就不收。
        """
        item = self.model_pool.get(str(model or "").strip()) or {}
        ok = item.get("image_data_uri", True) is not False
        _, extra = self._virtual_candidate_meta(model)
        if extra is not None:
            ok = ok and extra
        return ok

    def health_snapshot(self, cid):
        m = self.health_monitor
        return m.snapshot(cid) if m is not None else None

    def reset_breaker(self, cid):
        b = self._breakers.get(cid)
        if b is not None:
            b.record_success()

    def pool_providers_for(self, model):
        """资源池里该模型**对外可用**的供应商列表；池为空返回 None（兼容模式）。

        池非空但模型未登记时返回空列表——按严格白名单语义，该模型对外不可用。
        配置里停用或主动检测判定不可达的供应商会被过滤掉：否则裸名会因
        「登记了但早已停用的供应商」被误判为 ambiguous_model。
        """
        if not self.model_pool:
            return None
        item = self.model_pool.get((model or "").strip())
        if not item:
            return []
        return [cid for cid in (item.get("providers") or [])
                if self.is_usable(cid) and self.is_model_usable(model, cid)]

    def is_open(self, cid) -> bool:
        b = self._breakers.get(cid)
        return bool(b and b.snapshot()["state"] != CLOSED)

    def available(self, model=None):
        """按优先级列出当前可用通道（可熔断判断 + 模型能力过滤）。

        这里只调 _Breaker.peek()（只读、不消耗探针）：列候选不等于发请求，
        真正发请求时 routes 层再调 breaker_allow() 消耗半开名额。若这里用
        allow()，光是构建链就把 half_open_probes 个名额耗光，真实请求永远
        被拒，熔断再也不会恢复。冷却到期转 HALF_OPEN 由 peek/snapshot 完成。
        """
        # 资源池非空时严格限制在该模型登记的供应商范围内（白名单）
        allowed = None
        if self.model_pool and model:
            item = self.model_pool.get(str(model).strip())
            if item:
                allowed = set(item.get("providers") or [])
            else:
                allowed = set()  # 池内未登记的模型，没有任何可用通道

        out = []
        for a in self.adapters:
            if not self.is_usable(a):
                continue
            if allowed is not None and a.cid not in allowed:
                continue
            if not self._breakers[a.cid].peek():
                continue  # OPEN 未到期 / HALF_OPEN 探针已满（只读，不消耗名额）
            if model is not None and not a.supports_model(model):
                continue
            if model is not None and not self.is_model_usable(model, a.cid):
                continue  # 模型级检测判下架/持续失败（按配置决定是否拦截）
            out.append(a)
        return out

    def ordered_for_model(self, model, avail, body=None):
        """按资源池里的提供者顺序排列候选通道；池中没列的排在后面（通道优先级兜底）。

        开启动态排序后，改用与管理页同一套五层排序（仅作用于这个模型的供应商）。
        优先模型名单独立于动态开关：命中名单的 (模型, 供应商) 稳定提前。
        """
        if not avail:
            return avail
        ranker = self.dynamic_ranker
        if ranker is not None and ranker.enabled:
            inputs = [build_entry(self, model, a, i, body)
                      for i, a in enumerate(avail)]
            ordered, _ = ranker.rank(inputs, scope="model:" + str(model))
            result = [e["_adapter"] for e in ordered]
        else:
            entry = self.model_pool.get((model or "").strip())
            if not entry:
                result = list(avail)
            else:
                rank = {cid: i for i, cid in enumerate(entry.get("providers") or [])}
                result = (sorted(avail, key=lambda a: (
                    rank.get(a.cid, 10 ** 6), a.priority, a.cid)) if rank
                    else list(avail))
        if ranker is None:
            return result
        try:
            cfg = ranker.current_config()
        except Exception:  # noqa: BLE001
            cfg = {}
        return [a for _, a in preferred_pairs_first(
            [(model, a) for a in result], cfg)]

    def tunnel_model(self, model, client_key="", body=None):
        """auto 模式通道队列：会话亲和优先 + 资源池顺序 + 通道优先级。"""
        pinned = self._affinity.get(client_key) if client_key else None
        avail = self.ordered_for_model(model, self.available(model), body)
        if not avail:
            return [], None
        if pinned:
            p = self.by_id(pinned)
            if (p and self.is_usable(p)
                    and self._breakers[p.cid].snapshot()["state"] != OPEN
                    and p.supports_model(model)):
                rest = [a for a in avail if a.cid != pinned]
                return [p] + rest, pinned
        return avail, None

    # ---------------------------------------------------------------- 决策

    @staticmethod
    def _decide(exc: UpstreamError):
        """根据错误分类决定是否切换/熔断。返回 (switch, breaker)。"""
        # 瞬态故障（上游超时等）：仍切换到下一通道，但不计入熔断，
        # 避免一次偶发卡死让整条通道冷却、连累后续所有请求。
        if getattr(exc, "no_breaker", False):
            return True, False
        if exc.kind in (UPSTREAM_UNAVAILABLE, RISK_COOLDOWN):
            return True, True
        if exc.kind == UPSTREAM_REJECTED:
            return False, False   # 请求问题，切谁都一样
        if exc.kind == SOFT_ERROR:
            return True, False    # 软失败：可切下一通道，但不熔断
        return True, True         # 未知一律按通道故障处理

    def _on_success(self, a: Adapter):
        self._breakers[a.cid].record_success()
        # 链上其它已尝试但失败的通道，不重置（保持各自熔断状态）

    def _on_failure(self, a: Adapter, exc: UpstreamError):
        switch, breaker = self._decide(exc)
        if breaker:
            self._breakers[a.cid].record_failure()
        else:
            # 请求自身问题/软失败/瞬态：不计熔断，但必须归还半开探针名额，
            # 否则 HALF_OPEN 探针被这一次用掉后永久卡住（2026-12-22 MiniMax-M4）。
            self._breakers[a.cid].release_probe()
        return switch

    # ---------------------------------------------------------------- 主入口

    def fallback_candidates(self, exclude_pairs=(), client_ip="", body=None,
                            router=None):
        """原候选链耗尽后，按指定虚拟池的轮换/动态排序规则给出其它模型候选。

        返回 [(model, adapter), ...]，已排除 exclude_pairs（(model, cid) 二元组）。
        遵循 router.ordered_entries：策略轮换、动态排序、优先模型、资源池供应商
        顺序、模态/熔断/可用性过滤全部一致。router 为空时退回内置 auto_router，
        保持旧调用签名不变。资源池为空（兼容模式）时没有候选，返回空列表。
        """
        if router is None:
            router = getattr(self, "auto_router", None)
        if router is None:
            return []
        seen = set()
        for pair in (exclude_pairs or ()):
            try:
                seen.add((str(pair[0]), str(pair[1])))
            except Exception:
                continue
        try:
            entries = router.ordered_entries(client_ip or "", body, trace=None) or []
        except Exception:  # noqa: BLE001 选路异常不能影响主链路
            return []
        out = []
        for model, adapter in entries:
            pair = (str(model), str(getattr(adapter, "cid", "")))
            if pair in seen:
                continue
            if not self.is_usable(adapter):
                continue
            if not self.is_model_usable(model, adapter.cid):
                continue
            seen.add(pair)
            out.append((model, adapter))
        return out

    def build_chain(self, body: dict, client_ip="") -> dict:
        """选路：产出「待尝试通道链」（按优先级 + 会话亲和），不发起真实请求。

        - body["pool_channel"] 指定通道：直连（绕过熔断判断，仅校验存在性）
        - 否则 auto 模式：按优先级/亲和排序的通道队列（已过滤熔断中的通道）

        返回 {"ok": True, "chain": [Adapter...], "via": str, "auto": bool, "key": str,
              "forced": bool}
             或 {"ok": False, "error": ..., "error_type": ...}
        实际调用与熔断记录由调用方（路由层）在链上逐个执行。
        """
        model = (body.get("model") or "").strip()
        key = affinity_key(client_ip, model)

        forced = (body.get("pool_channel") or "").strip()
        if forced:
            a = self.by_id(forced)
            if a is None:
                return {"ok": False, "error": "未知通道 %r" % forced,
                        "error_type": "unknown_channel"}
            if not a.enabled:
                return {"ok": False, "error": "通道 %r 已停用" % forced,
                        "error_type": "unknown_channel"}
            if not self.is_reachable(a.cid):
                h = self.health_snapshot(a.cid) or {}
                return {"ok": False,
                        "error": "通道 %r 网络不可达，已同步停用其下模型%s"
                                 % (forced, "（%s）" % h.get("detail") if h.get("detail") else ""),
                        "error_type": "channel_unavailable"}
            self._affinity.pin(key, a.cid)
            return {"ok": True, "chain": [a], "via": forced, "auto": False,
                    "forced": True, "key": key}

        queue, pinned = self.tunnel_model(model, key, body)
        if not queue:
            return {"ok": False, "error": "没有可用通道（全部熔断或模型不被支持）",
                    "error_type": "no_available_channel"}
        via = pinned if pinned else queue[0].cid
        return {"ok": True, "chain": queue, "via": via, "auto": True,
                "forced": False, "key": key}

    def breaker_allow(self, cid) -> bool:
        """对应通道当前是否放行（半开源会限流探针次数）。"""
        b = self._breakers.get(cid)
        return b.allow() if b else True

    def release_probe(self, cid) -> None:
        """归还半开探针（请求被取消/未完成时由路由层调用，不计成功也不计失败）。"""
        b = self._breakers.get(cid)
        if b is not None:
            b.release_probe()

    def pin_key(self, key, cid):
        """会话亲和钉住：key -> 通道 cid（由路由层在通道成功时调用）。"""
        self._affinity.pin(key, cid)

    def record_success(self, a: Adapter):
        self._on_success(a)

    def record_failure(self, a: Adapter, exc) -> bool:
        """记录失败并返回「是否应继续切下一通道」。"""
        return self._on_failure(a, exc)

    # ---------------------------------------------------------------- 状态

    def carry_over(self, old):
        """热重载整池重建后，把旧池的运行时状态迁到本池，只有冷启动才真正清零。

        迁移对象：adapter 的当次调用统计（调用数/成功率/延迟/token/最近错误）、
        熔断器状态、会话亲和。这些一清零，管理页总览的"当次计数"就归零重算，
        与「仅冷启动清零」的预期不符。历史累计 token（TOKEN_LEDGER）与最近请求
        （RECENT_BUFFER）是独立落盘对象，不在此列，本就不受影响。

        按 cid 匹配：仅迁移本池仍存在且启用的通道；被删除或停用的通道状态自然
        丢弃，新增通道从零开始。熔断阈值/冷却随新配置，只搬运行时计数字段。
        """
        if old is None:
            return
        old_adapters = {a.cid: a for a in getattr(old, "adapters", [])}
        live_cids = {a.cid for a in self.adapters if a.enabled}
        migrated = []
        for a in self.adapters:
            prev = old_adapters.get(a.cid)
            if prev is None or not a.enabled:
                continue
            with prev._lock:
                old_stats = dict(prev._stats)
            with a._lock:
                a._stats.update(old_stats)
            old_breaker = getattr(old, "_breakers", {}).get(a.cid)
            new_breaker = self._breakers.get(a.cid)
            if old_breaker is not None and new_breaker is not None:
                with old_breaker.lock:
                    bs = (old_breaker.state, old_breaker.fails,
                          old_breaker.open_until, old_breaker.probes)
                with new_breaker.lock:
                    (new_breaker.state, new_breaker.fails,
                     new_breaker.open_until, new_breaker.probes) = bs
            migrated.append(a.cid)
        old_aff = getattr(old, "_affinity", None)
        if old_aff is not None and self._affinity is not None:
            with old_aff.lock:
                pins = dict(old_aff._map)
            # _map 的值是 (channel_id, ts)，channel_id 又可能是 cid 或
            # (model, cid)（auto-router）。只迁指向仍在通道的钉住记录，
            # 别把已删/停用的带进新池，否则会钉住一个不存在的通道。
            kept = {}
            for key, val in pins.items():
                channel = val[0] if isinstance(val, (tuple, list)) and len(val) == 2 else val
                cid = channel[1] if isinstance(channel, (tuple, list)) and len(channel) == 2 else channel
                if cid in live_cids:
                    kept[key] = val
            with self._affinity.lock:
                self._affinity._map.update(kept)
        return migrated

    def snapshot(self):
        def _health(a):
            # 管理页每 3 秒轮询一次：网络型供应商用监测器的缓存结果，
            # 避免每次概览都做一轮 TCP 连接；web 的 health() 是纯本地判断，实时取。
            hc = self.health_snapshot(a.cid)
            if hc and hc.get("last_check") and a.kind != "web":
                return {"ok": bool(hc.get("ok")), "detail": hc.get("detail") or ""}
            return a.health()

        return {
            "adapters": [
                {
                    "cid": a.cid, "name": a.name, "kind": a.kind,
                    "priority": a.priority, "enabled": a.enabled,
                    "models": [m.get("id") for m in a.list_models()],
                    "stats": a.stats(),
                    "breaker": self._breakers[a.cid].snapshot(),
                    "health": _health(a),
                    "reachable": self.is_reachable(a.cid),
                    "usable": self.is_usable(a),
                    "reachability": self.health_snapshot(a.cid),
                }
                for a in self.adapters
            ],
            "prefer_official": self.prefer_official,
            "affinity_window": self._affinity.window,
            "health_check": self.health_monitor.describe() if self.health_monitor else None,
            "model_health": self.model_health.describe() if self.model_health else None,
            "auto_router": self.auto_router.describe(),
            "auto_pools": [r.describe() for r in self.auto_pools],
        }
