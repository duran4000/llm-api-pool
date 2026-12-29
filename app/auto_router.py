"""
虚拟 auto 模型（不属于任何供应商）
=================================
客户端选 `auto-router` 时，服务端按后台配置的策略从资源池里挑真实模型，
再按候选顺序逐个尝试（熔断/失败自动轮换到下一候选）。

策略（config.auto_router.strategy）：
  priority    按资源池登记顺序，首个可用候选优先；失败后顺序轮换（默认）
  round_robin 每轮从游标位置开始，再顺序轮换；游标按 rotation_scope 计
  best        按候选供应商的成功率 / 平均延迟排序（数据不足时按优先级）
  random      随机起点，再顺序轮换

虚拟模型不是某个供应商提供的真实模型，因此：
  - 不参与「池内登记 (模型, 供应商)」白名单校验（它自身按配置注册）
  - /v1/models 里以 owned_by="llm-api-pool"、virtual=true 标识
  - 不可与真实模型 id 重名（配置校验会拦）
"""
import random
import threading

from common import MODEL_CID_SEP
from dynamic_rank import (DYNAMIC_RANKER, SINK_STATES, build_entry, is_preferred,
                          normalize_preferred, preferred_pairs_first, preferred_rank)

DEFAULT_ID = "auto-router"
# 同一会话钉住（模型，供应商）的时长。默认 10 分钟：连续对话中用户读回复、
# 复制代码的间隔远超原来的 15 秒，窗口太短会导致同一会话换模型。
DEFAULT_AFFINITY_WINDOW = 600.0
STRATEGIES = ("priority", "round_robin", "best", "random", "dynamic")
ROTATION_SCOPES = ("client", "global")
MODALITY_PART_TYPES = {
    "image": ("image_url", "image", "input_image"),
    "audio": ("audio", "input_audio", "audio_url"),
    "video": ("video", "video_url", "input_video"),
}
MODALITY_NAMES = {"image": "图形", "audio": "音频", "video": "视频"}


def _note_skip(trace, model, cid, reason):
    """记录一次候选淘汰原因（只留前若干条，避免日志爆炸）。"""
    if trace is not None:
        skips = trace["skipped"]
        if len(skips) < 12:
            skips.append({"model": model, "cid": cid, "reason": reason})


def has_data_uri_image(messages):
    """请求里的图片是否是内联 data URI（有些上游如 MiniMax 只收 http URL）。"""
    for msg in messages or []:
        if not isinstance(msg, dict):
            continue
        content = msg.get("content")
        if not isinstance(content, list):
            continue
        for part in content:
            if not isinstance(part, dict):
                continue
            if str(part.get("type") or "").strip().lower() not in MODALITY_PART_TYPES["image"]:
                continue
            url = part.get("image_url")
            url = url.get("url") if isinstance(url, dict) else url
            if isinstance(url, str) and url.lower().startswith("data:"):
                return True
    return False


def request_modalities(messages):
    """请求里实际出现的模态集合（text 永远算基础模态）。"""
    found = {"text"}
    for msg in messages or []:
        if not isinstance(msg, dict):
            continue
        content = msg.get("content")
        if not isinstance(content, list):
            continue
        for part in content:
            if not isinstance(part, dict):
                continue
            ptype = str(part.get("type") or "").strip().lower()
            if ptype == "text":
                found.add("text")
                continue
            for modality, types in MODALITY_PART_TYPES.items():
                if ptype in types or any(k in part for k in types):
                    found.add(modality)
                    break
    return found


class AutoRouter:
    """资源池之上的虚拟模型选择器。无配置时默认关闭，保持老配置行为不变。"""

    def __init__(self, pool, config=None):
        self.pool = pool
        raw = config if isinstance(config, dict) else None
        self.enabled = bool(raw.get("enabled", True)) if raw is not None else False
        self.id = (str(raw.get("id") or DEFAULT_ID).strip() if raw else DEFAULT_ID) or DEFAULT_ID
        strategy = str(raw.get("strategy") or "priority").strip().lower() if raw else "priority"
        self.strategy = strategy if strategy in STRATEGIES else "priority"
        scope = str(raw.get("rotation_scope") or "client").strip().lower() if raw else "client"
        self.rotation_scope = scope if scope in ROTATION_SCOPES else "client"
        try:
            window = float(raw.get("affinity_window", DEFAULT_AFFINITY_WINDOW)) if raw else DEFAULT_AFFINITY_WINDOW
        except (TypeError, ValueError):
            window = DEFAULT_AFFINITY_WINDOW
        self.affinity_window = max(0.0, min(86400.0, window))
        self.candidates = self._normalize_candidates(raw.get("candidates") if raw else None)
        # 每个池自己的优先模型名单：None = 回退顶层 dynamic_sort.preferred_models，
        # 显式 [] = 该池不使用优先模型。与全局名单共用一套归一化与比较口径。
        self.preferred_models = (normalize_preferred(raw.get("preferred_models"))
                                 if raw is not None
                                 and raw.get("preferred_models") is not None else None)
        self._lock = threading.Lock()
        self._cursor = 0
        self._client_cursors = {}

    @staticmethod
    def _normalize_candidates(raw):
        """候选项归一化为 [{"model": str, "providers": [cid, ...], ...}]。

        候选自己的模态元数据（capabilities / image_data_uri）与实测窗口
        （context_length）一并保留：同一模型的这些值在资源池条目与虚拟池
        候选各存一份，选路时由 ChannelPool.model_capabilities() 合并，
        对外 /v1/models 也按每池候选自己的窗口算最小值，丢掉这份会读到旧值。
        """
        if not isinstance(raw, list):
            return []
        out = []
        seen = set()
        for item in raw:
            if not isinstance(item, dict):
                continue
            model = str(item.get("model") or "").strip()
            if not model or model in seen:
                continue
            provs = item.get("providers") or []
            if not isinstance(provs, list):
                provs = []
            clean = []
            for cid in provs:
                cid = str(cid).strip()
                if cid and cid not in clean:
                    clean.append(cid)
            cand = {"model": model, "providers": clean}
            if "enabled" in item:
                cand["enabled"] = item.get("enabled") is not False
            caps = item.get("capabilities")
            if isinstance(caps, str):
                caps = caps.replace("，", ",").split(",")
            if isinstance(caps, list):
                norm = []
                for c in caps:
                    name = str(c or "").strip().lower()
                    if name and name not in norm:
                        norm.append(name)
                if norm:
                    cand["capabilities"] = norm
            if "image_data_uri" in item:
                cand["image_data_uri"] = item.get("image_data_uri") is not False
            if "context_length" in item:
                try:
                    ctx = int(item.get("context_length"))
                except (TypeError, ValueError):
                    ctx = 0
                if 1024 <= ctx <= 50_000_000:
                    cand["context_length"] = ctx
            seen.add(model)
            out.append(cand)
        return out

    # ---------------------------------------------------------------- 查询

    def is_virtual(self, model) -> bool:
        return self.enabled and (model or "").strip() == self.id

    def _candidate_specs(self):
        """展开候选项：显式配置优先；未配置则用资源池全部模型（按池内顺序）。"""
        if self.candidates:
            # 勾掉（enabled=false）的候选不参与选路/对外窗口/健康检测。
            return [(c["model"], list(c["providers"])) for c in self.candidates
                    if c.get("enabled", True)]
        return [(mid, list(item.get("providers") or []))
                for mid, item in (getattr(self.pool, "model_pool", {}) or {}).items()]

    def _breaker_peek(self, cid) -> bool:
        """只读判断熔断是否放行（不消耗半开探针，避免提前占用名额）。"""
        b = self.pool._breakers.get(cid)
        return b.peek() if b is not None else True

    def _breaker_skip_reason(self, cid) -> str:
        """候选被熔断挡住时给管理页/请求历史的原因文案。

        OPEN 是「熔断中」；HALF_OPEN 名额已用尽是「半开探测中（等探针结果）」
        —— 通道本身并没有再失败，只是半开探针在跑、名额被占着，写「熔断中」
        会让人以为通道刚又挂了（2026-12-22 MiniMax-M4 被 4xx 探针卡死时）。
        """
        b = self.pool._breakers.get(cid)
        state = b.snapshot()["state"] if b is not None else "closed"
        return "半开探测中" if state == "half_open" else "熔断中"

    def _entries(self, body=None, trace=None):
        """候选 (模型, 供应商) 列表，已过滤停用/熔断/不支持/未登记。

        请求带图片/音频/视频时，跳过能力清单里缺该项的模型；
        只要还有一个覆盖全部所需模态的候选，就不拿不支持的模型试错。
        trace 非空时顺带记下请求模态和每个候选被淘汰的原因，供管理页展示。
        """
        out, seen = [], set()
        messages = (body or {}).get("messages")
        needed = request_modalities(messages) - {"text"}
        data_uri = has_data_uri_image(messages)
        if trace is not None:
            trace["modalities"] = ["text"] + [m for m in ("image", "audio", "video")
                                              if m in needed]
            trace["data_uri"] = bool(data_uri)
        for model, providers in self._candidate_specs():
            wanted = list(providers) if providers else self.pool.pool_providers_for(model)
            # pool_providers_for 返回 None=兼容模式（无池），此时不限供应商
            if wanted is None:
                wanted = [a.cid for a in self.pool.adapters]
            for cid in wanted:
                a = self.pool.by_id(cid)
                if not a:
                    _note_skip(trace, model, cid, "通道不存在")
                    continue
                if not self.pool.is_usable(a):
                    _note_skip(trace, model, cid, "供应商不可用")
                    continue
                if not a.supports_model(model):
                    _note_skip(trace, model, cid, "通道无此模型")
                    continue
                if not self._breaker_peek(cid):
                    _note_skip(trace, model, cid, self._breaker_skip_reason(cid))
                    continue
                key = (model, cid)
                if key in seen:
                    continue
                seen.add(key)
                out.append((model, a))
        if needed:
            def skip_reason(entry):
                model = entry[0]
                missing = needed - self.pool.model_capabilities(model)
                if missing:
                    return "缺" + "/".join(MODALITY_NAMES.get(x, x)
                                          for x in sorted(missing))
                # 内联图片不能发给只收 http URL 的模型（MiniMax 实测）
                if data_uri and not self.pool.model_supports_data_uri_image(model):
                    return "不收内联图片"
                return ""

            covered = []
            for entry in out:
                reason = skip_reason(entry)
                if reason:
                    _note_skip(trace, entry[0], entry[1].cid, reason)
                else:
                    covered.append(entry)
            if covered:
                return covered
        return out

    def _next_offset(self, total, client_ip):
        if self.strategy == "round_robin" and total > 1:
            with self._lock:
                if self.rotation_scope == "global":
                    offset = self._cursor % total
                    self._cursor = (self._cursor + 1) % total
                else:
                    key = client_ip or ""
                    offset = self._client_cursors.get(key, 0) % total
                    self._client_cursors[key] = (offset + 1) % total
            return offset
        if self.strategy == "random" and total > 1:
            return random.randrange(total)
        return 0

    def _score(self, adapter):
        """best 策略排序键：成功率高的在前，同率按延迟低的在前。"""
        st = adapter.stats()
        rate = st.get("success_rate")
        latency = st.get("avg_latency") or 0
        # 尚无调用记录的通道给中性分，不因没数据被排到最后
        return (-(rate if rate is not None else 100.0), latency)

    def _rank_config(self):
        """动态排序配置 + 本池优先名单；动态排序关闭时也要读得到优先名单。

        池级 preferred_models 为 None 时沿用顶层 dynamic_sort 的名单（老配置行为），
        配了（含显式空列表）就用池自己的——每个资源池可以分别优先用完自己的套餐。
        """
        cfg = {}
        ranker = getattr(self.pool, "dynamic_ranker", None)
        if ranker is not None:
            try:
                cfg = dict(ranker.current_config())
            except Exception:  # noqa: BLE001 配置异常不该挡住选路
                pass
        if self.preferred_models is not None:
            cfg["preferred_models"] = list(self.preferred_models)
        return cfg

    def ordered_entries(self, client_ip="", body=None, trace=None):
        """返回本轮候选 [(模型, Adapter), ...]；跟随候选顺序可自动轮换。

        dynamic 策略（或全局 dynamic_sort.enabled）走五层动态排序，
        与管理页运行时视图共用 DynamicRanker。会话亲和仍在 build_chain 里
        最后提到队首，不会被动态顺序挤走。
        """
        entries = self._entries(body, trace=trace)
        if not entries:
            return []
        ranker = getattr(self.pool, "dynamic_ranker", None)
        dynamic = (self.strategy == "dynamic"
                   or bool(ranker is not None and ranker.enabled))
        cfg = self._rank_config()
        ranked_entries = None
        if ranker is not None and dynamic:
            inputs = [build_entry(self.pool, model, adapter, i, body)
                      for i, (model, adapter) in enumerate(entries)]
            # 五层排序里的「优先模型」层也用本池名单，别用全局那份串台。
            ordered, info = ranker.rank(inputs, force=self.strategy == "dynamic",
                                        config_override=cfg)
            ranked_entries = [(e["model"], e["_adapter"]) for e in ordered]
            if trace is not None:
                trace["dynamic"] = info.get("dynamic") or {}
        if ranked_entries is not None:
            # 动态排序优先于轮换策略：开动态时就是按分层走，关掉才回到原策略。
            # 观察档的轮转已由 ranker 内部按请求数推进，不再叠加 round_robin。
            result = ranked_entries
        else:
            offset = self._next_offset(len(entries), client_ip)
            result = entries[offset:] + entries[:offset]
            if self.strategy == "best":
                # 只按供应商质量重排起点后的局部顺序，保留「轮换」语义
                result.sort(key=lambda x: self._score(x[1]))
        # 优先模型独立于动态开关：关闭动态排序时也在手工/轮换顺序内提前。
        chosen = preferred_pairs_first(result, cfg)
        if trace is not None and chosen:
            # 动态排序本身已把优先模型排到队首时，这里的提前动作是空操作；
            # 但最近请求仍要写明「本轮是优先模型置顶」，不能只在非正式路径才留痕。
            pref = [m for m, a in chosen
                    if is_preferred(m, getattr(a, "cid", ""), cfg)][:3]
            if pref:
                trace["preferred_first"] = pref
        return chosen

    def build_chain(self, client_ip="", body=None):
        """产出与 pool.build_chain 同形的决策字典，另带 chain_models / routing。"""
        trace = {"modalities": ["text"], "data_uri": False, "skipped": []}
        entries = self.ordered_entries(client_ip, body, trace=trace)
        if not entries:
            return {"ok": False, "error": "虚拟模型 %s 没有可用候选（资源池为空或全部熔断）" % self.id,
                    "error_type": "no_available_channel", "routing": trace}
        # 会话亲和 key 带上池 id：多个虚拟地址池共用同一张亲和表，
        # 不加前缀会互相串模型。内置池 id 仍是 auto-router，旧配置兼容。
        key = "%s|%s" % (self.id, client_ip or "")
        # 会话亲和：钉的是「模型 + 供应商」，不只是供应商。动态排序可能把
        # 同一供应商下的另一个模型排到前面，只钉供应商挡不住同会话换模型。
        # 钉住的候选已不在列表里（下架/熔断/模态不匹配）才允许换，成功时
        # 路由层会重新钉住新的一对。
        pinned = self.pool._affinity.get(key, window=self.affinity_window)
        if pinned:
            if isinstance(pinned, (tuple, list)) and len(pinned) == 2:
                pm, pcid = str(pinned[0]), str(pinned[1])
                hit = next((e for e in entries
                            if e[0] == pm and e[1].cid == pcid), None)
            else:  # 兼容旧配置/旧内存里的纯 cid 钉住值
                pm, pcid = "", str(pinned)
                hit = next((e for e in entries if e[1].cid == pcid), None)
            # 优先名单有顺序：钉住的组合若比「当前可用的最靠前优先组合」靠后，
            # 必须让位，否则名单第 1 的模型恢复后会被上一轮钉住的第 4/5 位挡住。
            # 位次相同（含都在名单且并列）保持粘滞，不来回弹。
            cfg = self._rank_config()
            if hit:
                mh = getattr(self.pool, "model_health", None)

                def _available(model, adapter):
                    # 让位目标必须真是当前可用候选：额度耗尽/下架/探测失败/离线
                    # 这些硬门槛沉底的候选仍留在 entries 里（只是排末尾），
                    # 若把它们算进「最靠前优先模型」，可用的次位模型会被误判让位。
                    try:
                        if not self.pool.is_usable(adapter):
                            return False
                    except Exception:  # noqa: BLE001 判据异常按可用处理，不挡选路
                        pass
                    if mh is not None:
                        try:
                            s = mh.state_for(model, getattr(adapter, "cid", ""))
                            if s.get("state") in SINK_STATES:
                                return False
                        except Exception:  # noqa: BLE001
                            pass
                    return True

                if not _available(pm, hit[1]):
                    # 钉住的本身不可用（额度耗尽等）：照常换，但别扣「让位」的帽子。
                    trace["affinity_miss"] = "%s@%s（原钉住模型不可用）" % (pm, pcid)
                    hit = None
                else:
                    best_rank = None
                    for m, a in entries:
                        if not _available(m, a):
                            continue
                        r = preferred_rank(m, a.cid, cfg)
                        if r is not None and (best_rank is None or r < best_rank):
                            best_rank = r
                    pinned_rank = preferred_rank(pm, pcid, cfg)
                    if (best_rank is not None
                            and (pinned_rank is None or pinned_rank > best_rank)):
                        trace["affinity_miss"] = "%s@%s（让位优先模型）" % (pm, pcid)
                        hit = None
            if hit:
                entries = [hit] + [e for e in entries if e is not hit]
                trace["pinned"] = hit[1].cid
                trace["pinned_model"] = hit[0]
            elif "affinity_miss" not in trace:
                trace["affinity_miss"] = ("%s@%s" % (pm, pcid)) if pm else pcid
        adapters = [a for _, a in entries]
        return {
            "ok": True,
            "chain": adapters,
            "chain_models": [m for m, _ in entries],
            "via": adapters[0].cid,
            "key": key,
            "auto": True,
            "forced": False,
            "virtual": True,
            "virtual_model": self.id,
            "routing": trace,
        }

    def describe(self):
        """管理页 / 状态页展示用摘要。"""
        specs = self._candidate_specs()
        return {
            "enabled": self.enabled,
            "id": self.id,
            "strategy": self.strategy,
            "rotation_scope": self.rotation_scope,
            "preferred_models": (list(self.preferred_models)
                                 if self.preferred_models is not None else None),
            "candidates": [
                # 保留 disabled 候选的状态，管理页/状态页能看出哪个被勾掉了；
                # _candidate_specs() 已跳过 disabled，这里按原始列表补回 enabled。
                {"model": c["model"], "providers": list(c["providers"]),
                 "enabled": c.get("enabled", True)}
                for c in (self.candidates or [])
            ] if self.candidates else [{"model": m, "providers": p} for m, p in specs],
            "candidate_count": len(self._entries()),  # 只读，不推进 round_robin 游标
            "owned_by": "llm-api-pool",
        }
