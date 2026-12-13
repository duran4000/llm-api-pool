"""
OpenAI 兼容路由 + 状态端点
=========================
/v1/chat/completions   （支持 auto 多通道降级与指定通道）
/v1/models             （聚合池内各通道模型，去重）
/v1/status             （池子与通道状态，需鉴权）
/healthz               （免鉴权健康检查）
"""
import json
import logging
import time
import uuid
from pathlib import Path

from fastapi import APIRouter, Request, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool

from auto_router import request_modalities, has_data_uri_image
from base import UpstreamError
from client_origin import RESOLVER as DEFAULT_ORIGIN_RESOLVER
from common import estimate_tokens, MODEL_CID_SEP, parse_model_ref
from config_paths import logs_dir
from model_health import is_quota_exhausted
import rc_trace
import chain_fail_trace

router = APIRouter()

LLM_POOL_CHUNK_ID = "chatcmpl-"  # 统一前缀（实际 id 由各通道/网关生成）
REASONING_DIAG_PATH = logs_dir() / "reasoning_diag.jsonl"
RC_TRACE_PATH = rc_trace.RC_TRACE_PATH
CHAIN_FAIL_PATH = chain_fail_trace.CHAIN_FAIL_PATH


def _diag_reasoning_content(body, error, resolved=""):
    """reasoning_content 400 时记录消息结构（不记正文/token），供定位哪条历史消息漏字段。

    只对报错请求触发，正常请求零开销。落 logs/reasoning_diag.jsonl 追加写：
    每条消息记 role、reasoning_content 是否存在及长度、tool_calls 数、content 长度，
    绝不写消息正文，避免密钥/隐私泄露。
    """
    if "reasoning_content" not in str(error or "").lower():
        return
    try:
        messages = (body or {}).get("messages") or []
        rows = []
        for i, m in enumerate(messages):
            if not isinstance(m, dict):
                rows.append({"i": i, "role": "?", "rc": None})
                continue
            rc = m.get("reasoning_content")
            content = m.get("content")
            # rc: None=字段缺失, 0=空串, >0=字符数；非字符串按 -1 记
            rc_mark = (None if rc is None else
                       (len(rc) if isinstance(rc, str) else -1))
            rows.append({
                "i": i,
                "role": str(m.get("role") or ""),
                "rc": rc_mark,
                "tool_calls": len(m.get("tool_calls") or []) if isinstance(m.get("tool_calls"), list) else 0,
                "content_len": (len(content) if isinstance(content, (str, list)) else 0),
            })
        missing = [r["i"] for r in rows
                   if r["role"] == "assistant" and r["rc"] is None]
        # 时序对照：报错请求里，哪些 assistant 的历史指纹命中「我们发出时有 rc、
        # 客户端发回来时没了」。命中即为客户端存历史时丢字段的铁证。
        lost = rc_trace.analyze(RC_TRACE_PATH, rc_trace.request_view(messages))
        rec = {
            "ts": time.time(), "time": time.strftime("%H:%M:%S"),
            "error": str(error)[:200], "resolved": str(resolved or "")[:120],
            "n_messages": len(rows),
            "assistant_missing_rc": missing,
            "lost_rc_between_client": lost,
            "messages": rows,
        }
        REASONING_DIAG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with REASONING_DIAG_PATH.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:  # noqa: BLE001 诊断绝不能影响主链路
        pass


def _diag_chain_fail(cid, attempt_model, kind, error, latency, will_switch,
                     attempted, resolved=""):
    """候选通道调用失败时落盘原始原因，供降级事后定位。

    此前只有「降级自 X」的标记、没有 X 为什么失败——失败分支只记熔断计数，
    热重载又把计数清零。这里每次失败追加一条，绝不记请求正文。
    """
    try:
        chain_fail_trace.record(
            CHAIN_FAIL_PATH, phase="attempt_fail", cid=cid,
            attempt_model=str(attempt_model or "")[:120],
            resolved=str(resolved or "")[:120], kind=str(kind or "")[:80],
            error=str(error or ""), latency=round(latency or 0.0, 2),
            will_switch=bool(will_switch), attempted=list(attempted or []))
    except Exception:  # noqa: BLE001 诊断绝不能影响主链路
        pass

# ---------------------------------------------------------------- 鉴权


def _check_auth(request: Request):
    from app import API_KEYS, REQUIRE_KEY
    if not API_KEYS or not REQUIRE_KEY:
        return  # 未配置 keys 或显式关闭鉴权
    auth = request.headers.get("authorization", "")
    token = auth[7:] if auth.lower().startswith("bearer ") else auth
    if token not in API_KEYS:
        raise HTTPException(status_code=401, detail="Invalid API key")


def _cors(r):
    r.headers["Access-Control-Allow-Origin"] = "*"
    return r


# ---------------------------------------------------------------- 健康


@router.get("/healthz")
def healthz(request: Request):
    pool = request.app.state.pool
    adapters = pool.snapshot()["adapters"]
    ok_count = sum(1 for a in adapters if a["health"]["ok"])
    return {
        "status": "ok",
        "service": "llm-api-pool",
        "channels": len(adapters),
        "channels_ok": ok_count,
        "pool": {
            "fail_threshold": pool.fail_threshold,
            "cooldown": pool.cooldown,
        },
        "health_check": pool.health_monitor.describe() if pool.health_monitor else None,
        "time": int(time.time()),
    }


# ---------------------------------------------------------------- 模型聚合


def aggregate_models(pool) -> list:
    """对外模型列表。模型身份 = 模型名 + 供应商（通道），不是仅靠模型名。

    资源池（model_pool）非空时是**严格白名单**：只列池内启用的模型，
    且每个 (模型, 供应商) 组合都是独立条目，id = "模型名@供应商"。
    同一模型名由多个供应商提供 = 多个独立模型，不存在"裸 id 走 auto 首选"。
    资源池为空（老配置 / 尚未配置）时列全部通道模型，裸 id + @cid 变体，保持兼容。
    """
    providers = {}   # id -> [(cid, model_dict), ...]，按通道优先级顺序
    order = []       # 维持首次出现顺序
    for a in pool.adapters:
        # 供应商配置停用，或主动检测判定网络不可达 -> 其下模型同步对外不可用
        if not pool.is_usable(a):
            continue
        for m in a.list_models():
            mid = m.get("id")
            if not mid:
                continue
            if mid not in providers:
                providers[mid] = []
                order.append(mid)
            providers[mid].append((a.cid, m))

    pool_map = getattr(pool, "model_pool", {}) or {}
    if pool_map:
        # 白名单以资源池为准：池内登记的模型即使适配器未静态上报也要展示
        # （如 official 上游清单已变为 flash/v4-pro，适配器内置列表还没跟上）。
        # dict 的插入顺序即管理页拖动顺序。
        allowed_order = []
        for mid, item in pool_map.items():
            wanted = list(item.get("providers") or [])
            # providers 为空 = 该模型没有任何可用供应商（与 pool_providers_for 返回 [] 一致），
            # 必须从白名单里剔除：否则会出现"/v1/models 列得出、调用却报未登记"的错位。
            entries = [x for x in providers.get(mid, []) if x[0] in wanted]
            if not entries and wanted:
                # 适配器没上报，但池内登记的通道存在且启用 -> 合成最小描述
                for cid in wanted:
                    adapter = pool.by_id(cid)
                    if adapter and pool.is_usable(adapter):
                        entries.append((cid, {
                            "id": mid, "object": "model", "owned_by": cid, "created": 0,
                        }))
            if entries:
                providers[mid] = entries
                allowed_order.append(mid)
        order = allowed_order

    if pool_map:
        # 严格白名单：每个 (模型, 供应商) 组合是一个独立模型，id 带 @供应商。
        # 顺序 = 资源池拖动顺序 × 池内登记的供应商顺序。
        merged = []
        for mid in order:
            entry = pool_map.get(mid) or {}
            entries = providers[mid]
            wanted = list(entry.get("providers") or [])
            rank = {cid: i for i, cid in enumerate(wanted)}
            entries = sorted(entries, key=lambda x: (rank.get(x[0], 10 ** 6), x[0]))
            # 模型级检测判下架/持续失败时，该 (模型, 供应商) 不对外暴露
            entries = [x for x in entries if pool.is_model_usable(mid, x[0])]
            for cid, m in entries:
                item = dict(m)
                item["id"] = "%s%s%s" % (mid, MODEL_CID_SEP, cid)
                item["owned_by"] = cid
                item["channel"] = cid
                # 实测窗口优先于适配器内置表：前者来自上游报错，后者多为手写。
                if entry.get("context_length"):
                    item["context_length"] = entry["context_length"]
                    item["context_source"] = "measured"
                merged.append(item)
        virtual = _virtual_model_entry(pool)
        return ([virtual] if virtual else []) + merged

    # 兼容模式（资源池未配置）：裸 id + 多供应商时生成 @cid 变体
    merged = []
    for mid in order:
        entries = providers[mid]
        bare = dict(entries[0][1])   # 裸 id 沿用最高优先级通道的原始描述
        bare["channel"] = entries[0][0]
        merged.append(bare)
        if len(entries) > 1:
            for cid, m in entries:
                variant = dict(m)
                variant["id"] = "%s%s%s" % (mid, MODEL_CID_SEP, cid)
                variant["owned_by"] = cid
                variant["channel"] = cid
                merged.append(variant)
    virtual = _virtual_model_entry(pool)
    return ([virtual] if virtual else []) + merged


def _virtual_model_entry(pool):
    """虚拟 auto 模型的对外描述：不属于任何供应商，由服务端自动选路。"""
    router = getattr(pool, "auto_router", None)
    if not router or not router.enabled or not router._candidate_specs():
        return None
    out = {
        "id": router.id,
        "object": "model",
        "created": 0,
        "owned_by": "llm-api-pool",
        "channel": None,
        "virtual": True,
        "description": "虚拟自动模型：按后台策略从资源池挑选/轮换真实模型",
    }
    # 虚拟模型可能落到池中任一模型；对外报实测窗口的最小值时才不会误导客户端。
    measured = [int(x["context_length"]) for x in (getattr(pool, "model_pool", {}) or {}).values()
                if isinstance(x, dict) and str(x.get("context_length") or "").isdigit()]
    if measured:
        out["context_length"] = min(measured)
        out["context_source"] = "measured-min"
    return out


@router.get("/v1/models")
def models(request: Request):
    # 模型列表不需要鉴权（客户端连接前要先用它发现模型）
    pool = request.app.state.pool
    resp = JSONResponse({"object": "list", "data": aggregate_models(pool)})
    return _cors(resp)


# ---------------------------------------------------------------- 状态


@router.get("/v1/status")
def status(request: Request):
    _check_auth(request)
    pool = request.app.state.pool
    return _cors(JSONResponse(pool.snapshot()))


# ---------------------------------------------------------------- 对话


@router.post("/v1/chat/completions")
async def chat_completions(request: Request):
    _check_auth(request)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Body must be a JSON object")

    stream = bool(body.get("stream", False))
    client_ip = request.client.host if request.client else ""
    # 在请求刚进来时解析来源进程：此时客户端 socket 还在，晚一步可能已断开。
    # 测试夹具可能没挂 origin_resolver，用模块级实例兜底。
    resolver = getattr(request.app.state, "origin_resolver", DEFAULT_ORIGIN_RESOLVER)
    try:
        origin = resolver.resolve(client_ip,
                                  getattr(request.client, "port", 0) if request.client else 0,
                                  request.url.port or 0)
    except Exception:
        origin = {"name": "-", "kind": "unknown"}
    pool = request.app.state.pool

    raw_model = (body.get("model") or "").strip()
    # 虚拟 auto 模型：不绑定任何供应商，由服务端按后台策略从资源池挑真实模型。
    # 它自身不参与 (模型, 供应商) 白名单校验；每个候选真实模型都来自池内登记。
    is_virtual = pool.auto_router.is_virtual(raw_model)
    if is_virtual:
        explicit = (body.get("pool_channel") or "").strip()
        if explicit:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "虚拟模型 %s 会自动选供应商，不能同时指定 pool_channel=%s；"
                          "要固定供应商请用 模型@供应商" % (raw_model, explicit),
                          "type": "channel_conflict"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        chain_decision = pool.auto_router.build_chain(client_ip, body=body)
        base_model, cid_hint = "", None
    else:
        # 解析 "model@cid"：显式指定该模型走哪个通道（多提供商同 id 消歧）。
        # 语义等同 pool_channel：绕过熔断、直达目标通道；失败不降级到其他通道。
        base_model, cid_hint = parse_model_ref(raw_model)

    # 显式 @供应商先校验目标本身：配置停用 / 网络不可达要给出明确原因，
    # 不要被下面的白名单过滤成笼统的 unavailable_model。
    if cid_hint:
        target = pool.by_id(cid_hint)
        if target is None or not target.enabled:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型后缀指定了未知或已停用的通道 %r，可用通道：%s"
                          % (cid_hint, ", ".join(a.cid for a in pool.adapters)),
                          "type": "unknown_channel"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if not pool.is_reachable(cid_hint):
            h = pool.health_snapshot(cid_hint) or {}
            resp = JSONResponse(status_code=503, content={
                "error": {"message": "供应商 %r 网络不可达，其下模型已同步停用%s"
                          % (cid_hint, "（%s）" % h.get("detail") if h.get("detail") else ""),
                          "type": "channel_unavailable"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if not target.supports_model(base_model):
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "通道 %r 不支持模型 %r" % (cid_hint, base_model),
                          "type": "model_not_supported"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        explicit = (body.get("pool_channel") or "").strip()
        if explicit and explicit != cid_hint:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型后缀 @%s 与 pool_channel=%s 冲突"
                          % (cid_hint, explicit), "type": "channel_conflict"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)

    # 资源池严格白名单：池非空时只允许池内登记的 (模型, 供应商) 组合。
    # 同一模型多供应商 = 各自独立模型，必须带 @供应商 显式区分。
    pool_providers = None if is_virtual else pool.pool_providers_for(base_model)
    if pool_providers is not None:
        if not pool_providers:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 未在资源池登记，不可用" % base_model,
                          "type": "unavailable_model"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if cid_hint:
            if cid_hint not in pool_providers:
                resp = JSONResponse(status_code=400, content={
                    "error": {"message": "模型 %r 的供应商 %r 未在资源池登记，"
                              "已登记：%s" % (base_model, cid_hint,
                                          ", ".join(pool_providers) or "（无）"),
                              "type": "unavailable_model"},
                }, headers={"X-Bridge-Source": "none"})
                return _cors(resp)
        elif len(pool_providers) > 1:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 由多个供应商提供，请用 模型@供应商 指定：%s"
                          % (base_model, ", ".join(
                              "%s@%s" % (base_model, c) for c in pool_providers)),
                          "type": "ambiguous_model"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)

    # 显式指定模型却发了它不支持的模态：直接给明确错误，别把参数丢给上游
    # 换一句「xxx is not a multimodal model」再兜回来。
    needed = request_modalities(body.get("messages")) - {"text"}
    if not is_virtual and needed:
        missing = needed - pool.model_capabilities(base_model)
        if missing:
            cap_label = {"image": "图形", "audio": "音频", "video": "视频"}
            names = "、".join(cap_label.get(c, c) for c in sorted(missing))
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 不支持 %s 输入；请换用支持该能力的模型"
                          % (base_model, names),
                          "type": "modality_not_supported"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if "image" in needed and has_data_uri_image(body.get("messages")) \
                and not pool.model_supports_data_uri_image(base_model):
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 只接受 http(s) 图片 URL，"
                          "不支持内联 data URI 图片" % base_model,
                          "type": "modality_not_supported"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)

    # 选路用原始 model（含 @cid）作亲和键，避免 @cid 请求污染裸模型的亲和；
    # 注入 pool_channel 让 build_chain 走既有强制通道分支。
    # 裸名的白名单限制由 pool.available() 处理，保留熔断/降级语义。
    route_body = body
    if cid_hint:
        route_body = dict(body)
        route_body["pool_channel"] = cid_hint

    if not is_virtual:
        chain_decision = pool.build_chain(route_body, client_ip=client_ip)
    if not chain_decision["ok"]:
        etype = chain_decision.get("error_type", "unknown")
        status_code = {
            "no_available_channel": 503,
            "channel_unavailable": 503,
            "unknown_channel": 400,
        }.get(etype, 502)
        resp = JSONResponse(status_code=status_code, content={
            "error": {"message": chain_decision["error"], "type": etype},
        }, headers={"X-Bridge-Source": "none"})
        return _cors(resp)

    chain = chain_decision["chain"]
    via = chain_decision["via"]
    key = chain_decision["key"]
    forced = chain_decision.get("forced", False)
    chain_models = chain_decision.get("chain_models") or [base_model] * len(chain)

    # 调适配器时用裸模型名：上游不认识 @cid 后缀；虚拟模型则用本轮选中的真实模型。
    # 流式请求主动向上游要 usage：多数 OpenAI 兼容端点默认不发统计帧，客户端
    # （如 trae-cn）也不带 stream_options，管理页 token 就全是 0。
    call_body = body
    if stream and not body.get("stream_options"):
        call_body = dict(body)
        call_body["stream_options"] = {"include_usage": True}
    if cid_hint:
        call_body = dict(call_body)
        call_body["model"] = base_model

    model = raw_model

    # 虚拟模型应答附加头：让客户端/管理页看得到实际落在哪个真实模型上
    virtual_headers = {}
    if is_virtual:
        virtual_headers["X-Bridge-Virtual-Model"] = raw_model

    # 最近请求记录（管理页展示）
    # 虚拟模型附上本轮选路的模态与淘汰原因，便于解释「同一对话为何换了模型」
    routing = chain_decision.get("routing") if is_virtual else None

    def _log_recent(source, ok, error="", prompt=0, completion=0, latency=0.0,
                    resolved="", estimated=False, msg_id=""):
        extra = {}
        # MobileWork 的官方轮次ID：管理页与官方平台「消耗明细」按它一一对账。
        if msg_id:
            extra["msg_id"] = msg_id
        if routing:
            extra["modalities"] = routing.get("modalities") or ["text"]
            extra["data_uri"] = bool(routing.get("data_uri"))
            extra["skips"] = ["%s@%s：%s" % (s["model"], s["cid"], s["reason"])
                              for s in routing.get("skipped", [])]
            if routing.get("pinned"):
                extra["pinned"] = routing["pinned"]
                if routing.get("pinned_model"):
                    extra["pinned_model"] = routing["pinned_model"]
            if routing.get("affinity_miss"):
                extra["affinity_miss"] = routing["affinity_miss"]
            if routing.get("preferred_first"):
                extra["preferred_first"] = list(routing["preferred_first"])
            dyn = routing.get("dynamic") or {}
            if dyn.get("losses"):
                extra["rank_losses"] = list(dyn["losses"])
            if dyn.get("frozen"):
                extra["rank_frozen"] = dyn["frozen"]
        # 降级留痕：via 是决策链首，source 是实际成功通道；两者不同即发生过
        # 链首失败→切换。旧记录两列分属不同阶段，看着像错位，这里显式标注。
        if ok and via and source and source != via:
            extra["fallback_from"] = via
        try:
            request.app.state.recent_buffer.add(
                source=source, via=via, ok=ok, error=error,
                model=model, resolved=resolved, prompt_tokens=prompt,
                completion_tokens=completion, tokens_estimated=bool(estimated),
                caller=origin.get("name", "-"), caller_kind=origin.get("kind", "unknown"),
                latency=round(latency, 2), **extra)
        except Exception:
            pass
        # 真实模型名：虚拟模型取 resolved 里的名字，与健康度/选路同口径。
        # 额度耗尽时链首失败会走 source=none 兜底，此时 resolved 形如
        # "MiniMax-M3@minimax"，要靠它带出的 cid 把额度状态记到对应模型上；
        # 否则失败被丢掉，状态页会一直显示正常。
        stat_model, stat_hint = parse_model_ref(resolved or base_model)
        # 直接指定 "模型@供应商" 时链首失败不会回填 resolved，hint 在 raw_model 里。
        stat_hint = stat_hint or cid_hint
        stat_channel = source if source and source != "none" else (stat_hint or "")
        # 历史累计 token：只在成功且有 token 时入账。账本挂在 app.state，
        # 与管理页「重置统计」联动，但不受热重载重建 pool 影响。
        # 按 (真实模型, 供应商) 同时记明细，虚拟模型的 token 不挂在虚拟名上。
        if ok and (prompt or completion):
            try:
                ledger = getattr(request.app.state, "token_ledger", None)
                if ledger is not None:
                    ledger.add(prompt, completion, estimated=bool(estimated),
                               model=stat_model, channel=stat_channel)
            except Exception:  # noqa: BLE001 记账失败不能影响请求
                pass
        # 喂给模型级健康检测：按 (模型, 供应商) 累计真实调用成功率。
        # 虚拟模型用 resolved 里的真实模型名；source=none 不算样本。
        try:
            mh = getattr(request.app.state, "model_health", None)
            # source=none 只补额度失败：普通失败不知道是哪个通道，不算样本；
            # 额度错误是账户级事实，resolved 带出的 cid 足以归集。
            if mh is not None and stat_channel and (
                    source != "none" or is_quota_exhausted(error)):
                mh.record_call(stat_model, stat_channel, ok,
                               error=error, latency=latency)
        except Exception:
            pass

    # 在链上逐个尝试（带熔断记录 / 降级）
    attempted = []
    last_err = None
    last_resolved = ""
    resolved = ""  # 保证 _log_recent 在循环外调用时也能取到值
    for idx, adapter in enumerate(chain):
        cid = adapter.cid
        attempt_model = chain_models[idx] if idx < len(chain_models) else base_model
        attempt_body = call_body
        if is_virtual:
            attempt_body = dict(call_body)
            attempt_body["model"] = attempt_model
        resolved = "%s%s%s" % (attempt_model, MODEL_CID_SEP, cid) if is_virtual else ""
        if resolved:
            virtual_headers["X-Bridge-Resolved-Model"] = resolved
            last_resolved = resolved
        # 人工指定通道（pool_channel）绕过熔断判断：运维显式选择，可用于探测恢复
        if not forced and not pool.breaker_allow(cid):
            attempted.append(cid)
            last_err = "通道 %s 熔断中" % cid
            _diag_chain_fail(cid, attempt_model, "breaker_open", last_err,
                             0.0, True, attempted, resolved)
            continue
        attempted.append(cid)
        t0 = time.time()
        try:
            # 适配器全是同步 requests 调用：放进线程池，避免多个 agent 并发时
            # 阻塞事件循环（否则 /admin、/healthz 会被一个慢上游卡住）。
            result, out_model, usage = await run_in_threadpool(
                adapter.chat, attempt_body, stream=stream)
            # 成功：熔断复位 + 会话亲和钉住。虚拟 auto 模型钉「本轮真实模型 +
            # 供应商」，否则动态排序在同会话里仍能换成同一供应商的另一个模型。
            pool.record_success(adapter)
            pool.pin_key(key, (attempt_model, cid) if is_virtual else cid)
            latency = time.time() - t0
            if stream:
                # 流式响应要边转发边从上游 SSE 里抓 usage：OpenAI 兼容流会在
                # 结束帧带 usage，web 适配器也会自己发一帧。之前流式分支没记
                # token，管理页最近请求与总览统计全是 0（非流式正常）。
                usage_seen = {
                    "prompt_tokens": usage.get("prompt_tokens") or 0,
                    "completion_tokens": usage.get("completion_tokens") or 0,
                }
                completion_parts = []
                reasoning_parts = []  # 时序诊断：累计流里的 reasoning_content 增量
                buf = b""

                def relay(recorded=[False]):
                    nonlocal buf
                    try:
                        for chunk in result:
                            # chunk 可能是 bytes（official/mobilework 透传）或 str（web），
                            # 解析用字节副本，转发仍用原始 chunk 不改变输出类型。
                            buf += chunk if isinstance(chunk, bytes) else chunk.encode("utf-8")
                            while b"\n" in buf:
                                line, buf = buf.split(b"\n", 1)
                                text = line.strip()
                                if not text.startswith(b"data:"):
                                    continue
                                payload = text[5:].strip()
                                if not payload or payload == b"[DONE]":
                                    continue
                                try:
                                    obj = json.loads(payload)
                                except Exception:
                                    continue
                                u = obj.get("usage") or {}
                                if u.get("prompt_tokens") is not None:
                                    usage_seen["prompt_tokens"] = u["prompt_tokens"]
                                if u.get("completion_tokens") is not None:
                                    usage_seen["completion_tokens"] = u["completion_tokens"]
                                # 没有 usage 帧时用于本地估算，不影响转发内容
                                for choice in obj.get("choices") or []:
                                    delta = choice.get("delta") or {}
                                    if delta.get("content"):
                                        completion_parts.append(delta["content"])
                                    # 只累计文本型 rc 增量；content 片段用于指纹配对。
                                    # 不记正文到磁盘，仅内存累计后算 hash。
                                    if isinstance(delta.get("reasoning_content"), str):
                                        reasoning_parts.append(delta["reasoning_content"])
                            yield chunk
                    finally:
                        if not recorded[0]:
                            estimated = False
                            if (not usage_seen["prompt_tokens"]
                                    and not usage_seen["completion_tokens"]):
                                # 有些上游/代理即使收到 include_usage 也不发统计帧；
                                # 用请求messages+工具与回复增量做兜底估算，管理页标「≈」。
                                try:
                                    prompt_src = [body.get("messages") or []]
                                    if body.get("tools"):
                                        prompt_src.append(body["tools"])
                                    usage_seen["prompt_tokens"] = estimate_tokens(
                                        json.dumps(prompt_src, ensure_ascii=False))
                                    usage_seen["completion_tokens"] = estimate_tokens(
                                        "".join(completion_parts))
                                    estimated = True
                                except Exception:
                                    pass
                            adapter.record(True, latency=latency,
                                           prompt_tokens=usage_seen["prompt_tokens"],
                                           completion_tokens=usage_seen["completion_tokens"])
                            _log_recent(cid, True,
                                        prompt=usage_seen["prompt_tokens"],
                                        completion=usage_seen["completion_tokens"],
                                        latency=latency, resolved=resolved,
                                        estimated=estimated,
                                        msg_id=usage.get("_msg_id") or "")
                            # 时序诊断：本轮送出去的 assistant 指纹 + rc 长度。
                            # 用 content 拼回文本（多段）与空 tool_calls 算指纹，
                            # 与下一轮客户端发回的历史消息配对。
                            try:
                                rc_trace.record(RC_TRACE_PATH, {
                                    "phase": "out", "ts": time.time(),
                                    "time": time.strftime("%H:%M:%S"),
                                    "fp": rc_trace.fingerprint("".join(completion_parts)),
                                    "rc_len": sum(len(x) for x in reasoning_parts),
                                    "resolved": str(resolved or "")[:120],
                                })
                            except Exception:  # noqa: BLE001
                                pass
                            recorded[0] = True

                headers = {
                    "Cache-Control": "no-cache",
                    "X-Accel-Buffering": "no",
                    "X-Bridge-Source": cid,
                    "X-Bridge-Via": via,
                    "Access-Control-Allow-Origin": "*",
                }
                headers.update(virtual_headers)
                resp = StreamingResponse(relay(), media_type="text/event-stream",
                                         headers=headers)
                return resp
            adapter.record(True, latency=latency,
                           prompt_tokens=usage.get("prompt_tokens"),
                           completion_tokens=usage.get("completion_tokens"))
            _log_recent(cid, True,
                        prompt=usage.get("prompt_tokens") or 0,
                        completion=usage.get("completion_tokens") or 0,
                        latency=latency, resolved=resolved,
                        msg_id=usage.get("_msg_id") or "")
            try:
                _msg = ((result or {}).get("choices") or [{}])[0].get("message") or {}
                _v = rc_trace.response_view(_msg)
                rc_trace.record(RC_TRACE_PATH, {
                    "phase": "out", "ts": time.time(),
                    "time": time.strftime("%H:%M:%S"),
                    "fp": _v["fp"], "rc_len": _v["rc_len"],
                    "resolved": str(resolved or "")[:120],
                })
            except Exception:  # noqa: BLE001
                pass
            headers = {"X-Bridge-Source": cid, "X-Bridge-Via": via}
            headers.update(virtual_headers)
            resp = JSONResponse(content=result, headers=headers)
            return _cors(resp)
        except UpstreamError as exc:
            adapter.record(False, error=exc.message, latency=time.time() - t0)
            last_err = exc.message
            should_switch = pool.record_failure(adapter, exc)
            _diag_chain_fail(cid, attempt_model, exc.kind, exc.message,
                             time.time() - t0, should_switch, attempted, resolved)
            if not should_switch:
                # 请求本身问题（4xx）：切通道无意义，直接回
                _diag_reasoning_content(body, exc.message, resolved)
                _log_recent(cid, False, error=exc.message,
                            latency=time.time() - t0, resolved=resolved)
                content = {"error": {"message": exc.message, "type": exc.kind,
                                     "attempted": attempted}}
                if resolved:
                    content["error"]["resolved"] = resolved
                resp = JSONResponse(status_code=400, content=content,
                                    headers={"X-Bridge-Source": cid})
                return _cors(resp)
        except Exception as exc:  # noqa: BLE001 适配器内部未归类异常
            adapter.record(False, error="%r" % exc, latency=time.time() - t0)
            last_err = "%r" % exc
            fexc = UpstreamError("upstream_unavailable", "%r" % exc)
            switch = pool.record_failure(adapter, fexc)
            _diag_chain_fail(cid, attempt_model, fexc.kind, last_err,
                             time.time() - t0, switch, attempted, resolved)

    # 所有通道都失败
    _diag_reasoning_content(body, last_err, last_resolved)
    _log_recent("none", False, error=last_err, latency=0.0, resolved=last_resolved)
    content = {"error": {"message": "所有可用通道均失败：%s" % last_err,
                         "type": "all_upstreams_failed", "attempted": attempted}}
    if last_resolved:
        content["error"]["resolved"] = last_resolved
    resp = JSONResponse(status_code=502, content=content,
                        headers={"X-Bridge-Source": "none"})
    return _cors(resp)


# ---------------------------------------------------------------- 根


@router.get("/")
def root(request: Request):
    pool = request.app.state.pool
    return {
        "service": "LLM API Pool",
        "endpoints": ["/v1/chat/completions", "/v1/models", "/v1/status", "/healthz", "/admin"],
        "models": [m["id"] for m in aggregate_models(pool)],
        "hint": "Base URL 填 http://<host>:<port>/v1",
    }
