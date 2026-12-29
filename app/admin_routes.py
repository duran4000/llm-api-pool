"""
管理端点（仅本机可访问）
========================
GET  /admin                管理面板（HTML）
GET  /admin/api/overview   统计总览（卡片数据 + 通道状态 + 最近请求）
GET  /admin/api/status     通道/熔断/统计快照
GET  /admin/api/logs       实时日志
POST /admin/api/logs/clear 清空页面日志缓冲（不动磁盘日志）
GET  /admin/api/config     当前配置（脱敏展示）
PUT  /admin/api/config     保存配置（校验 -> 密钥合并 -> 原子写回 -> 热重载）
POST /admin/api/channels/{cid}/models/probe  探测该通道的模型列表（只读）
POST /admin/api/health/check  手工触发供应商可达性检测（可选 body {"cid": "..."}）
POST /admin/api/model-health/check  手工触发模型可用性检测（可选 body {"models":[...]}）
POST /admin/api/model-pool/capabilities  首次加入模型时的一次性能力探测（带缓存）
POST /admin/api/model-pool/context-probe  实测单个模型的上下文窗口（写回配置）
POST /admin/api/guard/clear  手动解除 web 风控
POST /admin/api/affinity/clear 清空会话亲和
POST /admin/api/breaker/reset 复位所有熔断器
POST /admin/api/stats/reset   重置性能统计（调用/健康度/探测）；token 与请求历史永不重置
GET  /admin/api/overview      另含 zhanlu_sessions：未结束的 zhanlu(Kilo) 后台会话
POST /admin/api/zhanlu/sessions/{sid}/abort  按完整 sid 结束指定后台会话
"""
import json
import time

from fastapi import APIRouter, Request, HTTPException, Body
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pathlib import Path

from admin_auth import (COOKIE_NAME, verify_credentials, verify_session,
                        session_cookie, clear_cookie, describe as describe_auth,
                        client_in_networks, list_networks)
from config_editor import (validate_config, merge_secrets, save_config,
                           mask_config, model_metadata_targets)
from model_probe import probe_channel
from capability_probe import CAPABILITY_PROBE
from context_probe import measure_context
from quiet_gate import describe as describe_quiet, is_active as quiet_is_active
from dynamic_rank import build_entry, entry_key
from routes import aggregate_models
from zhanlu_kilo_sessions import ACTIVE_SESSIONS

router = APIRouter()

ADMIN_UI_DIR = Path(__file__).resolve().parent / "ui"
ADMIN_HTML = ADMIN_UI_DIR / "admin.html"
# 与托盘字母 L 图标同源：由 tray.make_ico_bytes(ICON_GREEN) 生成
FAVICON_PATH = ADMIN_UI_DIR / "favicon.ico"


def _require_network(request: Request):
    """来源 IP 必须在 listen_networks 白名单内（默认含 localhost 与 100.64.0.0/28）。"""
    host = request.client.host if request.client else ""
    cfg = request.app.state.config
    if not client_in_networks(host, list_networks(cfg)):
        raise HTTPException(status_code=403, detail="admin only available from allowed networks")


def _require_admin(request: Request):
    _require_network(request)
    if not verify_session(request.app.state.config,
                          request.cookies.get(COOKIE_NAME, "")):
        raise HTTPException(status_code=401, detail="需要登录管理页面")


@router.post("/admin/api/login")
def admin_login(request: Request, body: dict = Body(...)):
    _require_network(request)
    user = str(body.get("username") or "")
    pwd = str(body.get("password") or "")
    if not verify_credentials(request.app.state.config, user, pwd):
        raise HTTPException(status_code=401, detail="用户名或密码错误")
    resp = JSONResponse({"ok": True, "username": user})
    session_cookie(request.app.state.config, resp)
    return resp


@router.post("/admin/api/logout")
def admin_logout(request: Request):
    _require_admin(request)
    resp = JSONResponse({"ok": True})
    clear_cookie(resp)
    return resp


@router.get("/admin/api/session")
def admin_session(request: Request):
    _require_network(request)
    ok = verify_session(request.app.state.config, request.cookies.get(COOKIE_NAME, ""))
    return JSONResponse({"authenticated": ok,
                         **describe_auth(request.app.state.config)})


@router.get("/admin", response_class=HTMLResponse)
def admin_page(request: Request):
    _require_network(request)
    return ADMIN_HTML.read_text(encoding="utf-8")


@router.get("/admin/favicon.ico")
def admin_favicon(request: Request):
    """站点图标：与托盘字母 L 图标一致（绿色圆底 + 白色 L）。"""
    return Response(content=FAVICON_PATH.read_bytes(), media_type="image/x-icon")


@router.get("/favicon.ico")
def site_favicon(request: Request):
    return admin_favicon(request)


def provider_runtime(pool) -> dict:
    """供应商当前运行状态（管理页总览/配置页共用）。

    优先级：配置停用 > 风控冷却 > 熔断 > 主动检测不可达 > 正常。
    熔断与可达性是两套独立机制（前者来自真实请求失败，后者来自主动探测），
    都要展示，方便判断资源池里的供应商该不该移除。
    """
    out = {}
    for a in pool.adapters:
        cid = a.cid
        hc = pool.health_snapshot(cid) or {}
        st = a.stats()
        call_latency = float(st.get("avg_latency") or 0) or None
        check_latency = hc.get("check_latency")
        state = "ok"
        detail = ""
        if not a.enabled:
            state, detail = "disabled", "配置中已停用"
        else:
            guard = getattr(a, "guard", None)
            if guard is not None and callable(getattr(guard, "in_cooldown", None)) \
                    and guard.in_cooldown():
                state = "cooling"
                detail = "风控冷却剩余 %ds" % guard.cooldown_remaining()
            else:
                breaker = pool._breakers.get(cid)
                bstate = breaker.snapshot()["state"] if breaker is not None else "closed"
                if bstate != "closed":
                    state = "open" if bstate == "open" else "half_open"
                    detail = "熔断器 %s" % bstate
                elif not pool.is_reachable(cid):
                    state, detail = "unreachable", "主动检测判定不可达"
        out[cid] = {
            "state": state,
            "detail": detail,
            "enabled": bool(a.enabled),
            "reachable": bool(pool.is_reachable(cid)),
            # 健康度 = 可达性探测存活次数 / 总次数；响应时长优先真实调用平均，
            # 没调用样本时退化用探测连接的耗时。
            "health_rate": hc.get("health_rate"),
            "health_ok": hc.get("probe_ok"),
            "health_total": hc.get("probe_total"),
            "response_latency": call_latency or check_latency or None,
            "latency_source": "real" if call_latency else ("probe" if check_latency else None),
        }
    return out


@router.get("/admin/api/overview")
def admin_overview(request: Request):
    """统计总览：卡片数据 + 通道状态 + 熔断 + 风控 + 最近请求。"""
    _require_admin(request)
    pool = request.app.state.pool
    recent = request.app.state.recent_buffer
    started_at = float(getattr(request.app.state, "started_at", 0) or 0)

    snap = pool.snapshot()
    total_ok = total_fail = prompt_tokens = completion_tokens = 0
    for a in snap["adapters"]:
        st = a["stats"]
        total_ok += st.get("ok", 0)
        total_fail += st.get("fail", 0)
        prompt_tokens += st.get("prompt_tokens", 0) or 0
        completion_tokens += st.get("completion_tokens", 0) or 0

    import time
    total = total_ok + total_fail
    stats = {
        "total": total,
        "success": total_ok,
        "failed": total_fail,
        "success_rate": round(total_ok / total * 100, 1) if total else None,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
        "uptime_seconds": int(time.time() - started_at) if started_at else 0,
    }

    adapters = []
    for a in snap["adapters"]:
        b = a["breaker"]
        st = a["stats"]
        hc = a.get("reachability") or {}
        call_lat = float(st.get("avg_latency") or 0) or None
        item = {
            "cid": a["cid"], "name": a["name"], "kind": a["kind"],
            "priority": a["priority"], "enabled": a["enabled"],
            "models": a["models"],
            "breaker_state": b["state"], "breaker_fails": b["fails"],
            "success_rate": st.get("success_rate"),
            "ok": st.get("ok", 0), "fail": st.get("fail", 0),
            "avg_latency": st.get("avg_latency", 0),
            "health_rate": hc.get("health_rate"),
            "health_ok": hc.get("probe_ok"),
            "health_total": hc.get("probe_total"),
            "response_latency": call_lat or hc.get("check_latency") or None,
            "latency_source": "real" if call_lat else ("probe" if hc.get("check_latency") else None),
            "last_error": st.get("last_error", ""),
            "health": a["health"],
            "reachable": a.get("reachable", True),
            "usable": a.get("usable", a.get("enabled", True)),
            "reachability": a.get("reachability"),
            "guard": None,
        }
        if a["kind"] == "web":
            try:
                item["guard"] = pool.by_id(a["cid"]).guard.snapshot()
            except Exception:
                pass
        adapters.append(item)

    # 资源池：配置登记（归因）与当前可用状态分开返回。
    # 不能把不可用供应商从 providers 里删掉——那会让管理页误显示「未指定供应商」，
    # 丢掉模型到底属于谁这个事实。对外可用性看 available_providers / provider_states。
    runtime = provider_runtime(pool)
    mh = getattr(request.app.state, "model_health", None)

    def _provider_state(cid):
        return runtime.get(cid, {}).get("state", "unknown")

    cfg_pool = request.app.state.config.get("model_pool") or []

    def _model_row(mid, providers, meta, enabled=True):
        providers = list(dict.fromkeys(providers or []))
        states = {cid: _provider_state(cid) for cid in providers}
        return {
            "id": mid,
            "providers": providers,                      # 配置登记，恒定保留
            "available_providers": [cid for cid, s in states.items() if s == "ok"],
            "provider_states": states,
            "enabled": enabled,
            # 能力标签以配置为准；原先漏带导致总览页一律回退显示「文本」，
            # 而供应商配置页读的是完整配置，两处口径不一致。
            "capabilities": meta.get("capabilities"),
            "image_data_uri": meta.get("image_data_uri"),
            "multimodal": meta.get("multimodal"),
            "context_length": meta.get("context_length"),
            "context_probe": meta.get("context_probe"),
            "model_health": (mh.by_model(mid) if mh is not None else []),
        }

    real_pool_models = []
    for m in cfg_pool:
        if not isinstance(m, dict) or not m.get("id") or m.get("enabled", True) is False:
            continue
        real_pool_models.append(_model_row(m["id"], m.get("providers"), m,
                                           m.get("enabled", True)))
    pool_models = real_pool_models

    # 动态运行时视图：与真实选路共用 DynamicRanker.preview，只在内存里算，
    # 绝不回写 model_pool 草稿；关掉开关页面立刻回到手工顺序。
    ranker = getattr(pool, "dynamic_ranker", None)
    dynamic_view = None
    if ranker is not None:
        inputs = []
        for i, m in enumerate(cfg_pool):
            mid = str(m.get("id") or "")
            if not mid or m.get("enabled", True) is False:
                continue
            cid = next((c for c in (m.get("providers") or [])
                        if pool.by_id(c) is not None), "")
            inputs.append(build_entry(pool, mid, pool.by_id(cid) if cid else None, i))
        ordered, info = ranker.preview(inputs, scope="admin:" + str(request.url.path))
        tiers = info.get("tiers") or {}
        dynamic_view = dict(ranker.describe())
        dynamic_view["rows"] = [{
            "id": e["model"], "index": e["index"],
            "tiers": tiers.get(entry_key(e)) or {},
            "health": e.get("health"), "latency": e.get("latency"),
            "state": e.get("state"),
        } for e in ordered]
        dynamic_view["tiers"] = tiers

    router = pool.auto_router
    virtual_rows = []
    for vr in pool.virtual_routers():
        candidates = list(dict.fromkeys(
            p for _, provs in vr._candidate_specs() for p in provs))
        virtual_rows.append({
            "id": vr.id,
            "providers": candidates,
            "available_providers": [cid for cid in candidates
                                    if _provider_state(cid) == "ok"],
            "provider_states": {cid: _provider_state(cid) for cid in candidates},
            "enabled": True,
            "virtual": True,
            "strategy": vr.strategy,
        })
    pool_models = virtual_rows + pool_models

    # 总览按资源池分组带出全部池内模型。原先只把虚拟池压成一个摘要行，
    # 自定义池里登记、但不在 auto-router 池的模型（如 MiniMax-M4）在总览看不到。
    # 内置 auto-router 候选留空时取的就是 auto-router 池全部模型，再单列一份
    # 会与它逐行重复；这里只保留内置池一组，标成 auto-router。
    pool_views = []
    ar_cfg = request.app.state.config.get("auto_router") or {}
    virtual_configs = [(str(ar_cfg.get("id") or "auto-router"), ar_cfg, True)]
    virtual_configs += [
        (str(p.get("id") or ""), p, False)
        for p in (request.app.state.config.get("auto_pools") or [])
        if isinstance(p, dict)
    ]
    for pid, vcfg, builtin in virtual_configs:
        if not pid:
            continue
        metas = {}
        for c in (vcfg.get("candidates") or []):
            if isinstance(c, dict) and c.get("model"):
                metas[str(c["model"])] = c
        specs = [(str(c["model"]), c.get("providers") or [])
                 for c in (vcfg.get("candidates") or [])
                 if isinstance(c, dict) and c.get("model")]
        if not specs:  # 候选留空 = 用 auto-router 池全部模型，按池内顺序
            specs = [(mid, list(item.get("providers") or []))
                     for mid, item in (getattr(pool, "model_pool", {}) or {}).items()]
        rows = []
        for mid, provs in specs:
            meta = metas.get(mid) or next(
                (m for m in cfg_pool if isinstance(m, dict)
                 and str(m.get("id")) == mid), {})
            # 候选可以单独勾掉（enabled=false）：这类行要在总览标「已停用」，
            # 但它仍属于该池，providers 保持登记值不变。
            row = _model_row(mid, provs, meta, meta.get("enabled", True) is not False)
            row["virtual_pool"] = pid
            rows.append(row)
        pool_views.append({
            "id": pid,
            "label": pid,
            "builtin": builtin, "virtual": True,
            "enabled": vcfg.get("enabled", True),
            "strategy": vcfg.get("strategy") or "priority",
            "rows": rows,
        })

    ledger = getattr(request.app.state, "token_ledger", None)
    token_history = ledger.snapshot() if ledger is not None else {
        "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
        "estimated_prompt_tokens": 0, "estimated_completion_tokens": 0,
        "updated_at": 0.0,
    }
    return JSONResponse({
        "stats": stats,
        "token_history": token_history,
        "adapters": adapters,
        "recent": recent.snapshot(limit=200),
        "pool": {"fail_threshold": pool.fail_threshold, "cooldown": pool.cooldown,
                 "prefer_official": pool.prefer_official,
                 "same_channel_retries": getattr(pool, "same_channel_retries", 1)},
        "model_pool": pool_models,
        "pool_views": pool_views,
        "provider_runtime": runtime,
        "auto_router": router.describe(),
        "auto_pools": [r.describe() for r in pool.auto_pools],
        "health_check": pool.health_monitor.describe() if pool.health_monitor else None,
        "model_health": mh.describe() if mh is not None else None,
        "quiet_hours": describe_quiet(request.app.state.config),
        # 未结束的 zhanlu 后台会话（进程内登记表，随总览 3s 轮询刷新）
        "zhanlu_sessions": ACTIVE_SESSIONS.describe_active(),
        "dynamic_sort": dynamic_view,
        "exposed_model_count": len({
            m["id"] for m in aggregate_models(pool)
        }),
    })


@router.get("/admin/api/status")
def admin_status(request: Request):
    _require_admin(request)
    pool = request.app.state.pool
    return JSONResponse(pool.snapshot())


@router.get("/admin/api/logs")
def admin_logs(request: Request, limit: int = 200):
    _require_admin(request)
    buf = request.app.state.log_buffer
    return JSONResponse({"logs": buf.snapshot(limit=int(limit))})


@router.post("/admin/api/logs/clear")
def admin_logs_clear(request: Request):
    _require_admin(request)
    request.app.state.log_buffer.clear()
    return JSONResponse({"ok": True})


@router.get("/admin/api/config")
def admin_config(request: Request):
    _require_admin(request)
    cfg = request.app.state.config
    return JSONResponse({
        "config": mask_config(cfg),
        "provider_runtime": provider_runtime(request.app.state.pool),
    })


@router.put("/admin/api/config")
async def admin_config_put(request: Request):
    """保存配置：校验 -> 合并密钥 -> 原子写回 -> 热重载。

    返回 {"ok": true, "message": ..., "restart_required": bool,
          "restart_reasons": [...]}。
    """
    _require_admin(request)
    try:
        raw = json.loads((await request.body()).decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="非法的 JSON 请求体")

    # 旧配置以磁盘为准（封禁现场由 _persist_guard 直接写盘、页面掩码不覆盖），
    # 同时用于内置通道保护：web / mobilework / zhanlu 可改名但不可删除。
    path = request.app.state.config_path
    old_cfg = request.app.state.config
    try:
        from app import load_config
        disk_cfg = load_config(path)
        if disk_cfg:
            old_cfg = disk_cfg
    except Exception:
        pass

    cfg, errors, warnings = validate_config(raw, old_cfg=old_cfg)
    if errors:
        return JSONResponse(status_code=400, content={
            "ok": False, "errors": errors, "warnings": warnings,
        })

    merged = merge_secrets(cfg, old_cfg)

    try:
        save_config(merged, path)
    except Exception as e:
        return JSONResponse(status_code=500, content={
            "ok": False, "errors": ["写入配置文件失败：%r" % e]})

    try:
        reload_info = request.app.state.apply_config(merged, app=request.app)
    except Exception as e:
        return JSONResponse(status_code=500, content={
            "ok": False, "errors": ["配置已写入，但热重载失败：%r（重启服务后生效）" % e]})

    msg = "配置已保存"
    if reload_info.get("restart_required"):
        msg += "；%s" % "；".join(reload_info.get("restart_reasons", []))
    if warnings:
        msg += "；注意：%s" % "；".join(warnings)
    return JSONResponse({
        "ok": True,
        "message": msg,
        "restart_required": reload_info.get("restart_required", False),
        "restart_reasons": reload_info.get("restart_reasons", []),
        "warnings": warnings,
        "channels": [c["id"] for c in merged.get("channels", [])],
    })


@router.post("/admin/api/channels/{cid}/models/probe")
def admin_probe_models(cid: str, request: Request):
    """探测单个通道的模型列表（只读，不写配置）。

    通道以当前生效配置为准；管理页草稿里刚改的 base_url / key 尚未保存时，
    探测的是已生效配置。返回 {ok, cid, kind, models, note, error}。
    """
    _require_admin(request)
    cfg = request.app.state.config
    ch = next((c for c in (cfg.get("channels") or []) if c.get("id") == cid), None)
    if ch is None:
        raise HTTPException(status_code=404, detail="未知通道 %r" % cid)
    # zhanlu_kilo（Kilo）/ zhanlu（直连）的内置清单只带手写 context_length；
    # 分别用 zl serve /provider 与直连 /gateway/v1/model/info 的官方模型
    # 元数据覆盖，避免把推测值显示成实测窗口。适配器同时传给 probe_channel，
    # 让官方元数据里新上线的模型（如 moma/kimi-k3.1-pro）也出现在检测清单里。
    kind = (ch.get("kind") or "").strip().lower()
    adapter = None
    if kind in ("zhanlu_kilo", "zhanlu"):
        adapter = request.app.state.pool.by_id(cid)
    result = probe_channel(ch, adapter=adapter)
    if kind in ("zhanlu_kilo", "zhanlu"):
        if adapter is not None and hasattr(adapter, "meta_for"):
            used = 0
            for m in result.get("models") or []:
                info = adapter.meta_for(m.get("id"))
                if not info or not info.get("context"):
                    continue
                m["context_length"] = info["context"]
                m["source"] = "provider-meta"
                inputs = "/".join(k for k, v in (info.get("input") or {}).items() if v)
                m["desc"] = "Zhanlu 官方元数据：窗口 %d tokens，输入 %s" % (
                    info["context"], inputs or "text")
                used += 1
            if used:
                prefix = ("来源：zl serve /provider 官方模型元数据"
                          if kind == "zhanlu_kilo"
                          else "来源：直连 /gateway/v1/model/info 官方模型元数据")
                new_n = sum(1 for m in (result.get("models") or [])
                            if m.get("discovered"))
                result["note"] = (prefix
                                  + "（%d 个模型的真实窗口与输入模态%s）"
                                  % (used,
                                     "，含 %d 个新发现模型" % new_n if new_n else ""))
    return JSONResponse(result)


@router.post("/admin/api/health/check")
async def admin_health_check(request: Request):
    """手工触发可达性检测。body 可选 {"cid": "xxx"}；留空检测全部供应商。

    返回 {ok, checked, results, down}；down 是当前判定不可达的供应商列表。
    """
    _require_admin(request)
    pool = request.app.state.pool
    monitor = pool.health_monitor
    if monitor is None:
        return JSONResponse({"ok": False, "error": "可达性监测未启用"})
    cid = ""
    try:
        raw = await request.body()
        if raw:
            cid = str((json.loads(raw.decode("utf-8")) or {}).get("cid") or "").strip()
    except Exception:
        raise HTTPException(status_code=400, detail="非法的 JSON 请求体")
    if cid and pool.by_id(cid) is None:
        raise HTTPException(status_code=404, detail="未知供应商 %r" % cid)
    quiet = quiet_is_active(request.app.state.config)
    results = monitor.check_all([cid] if cid else None)
    return JSONResponse({
        "ok": True,
        "checked": len(results),
        "results": results,
        "quiet": quiet,
        "note": "安静时段内跳过主动检测，统计保持不变" if quiet else "",
        "down": sorted(k for k, v in monitor.snapshot().items() if v.get("down")),
    })


@router.post("/admin/api/model-health/check")
async def admin_model_health_check(request: Request):
    """手工触发模型可用性检测。body 可选 {"models": ["m1", ...]}；留空检测全部。

    清单核对可能打上游 /models（有网络开销但不产生 token）；极小探测默认关闭。
    手工检测会忽略探测冷却、强制重发极小 chat（若已开启）。
    """
    _require_admin(request)
    mh = getattr(request.app.state, "model_health", None)
    if mh is None:
        return JSONResponse({"ok": False, "error": "模型可用性检测未启用"})
    models = []
    try:
        raw = await request.body()
        if raw:
            data = json.loads(raw.decode("utf-8")) or {}
            models = [str(m).strip() for m in (data.get("models") or []) if str(m).strip()]
    except Exception:
        raise HTTPException(status_code=400, detail="非法的 JSON 请求体")
    quiet = quiet_is_active(request.app.state.config)
    rows = mh.check_all(models or None, force=True)
    return JSONResponse({
        "ok": True,
        "checked": len(rows),
        "models": rows,
        "quiet": quiet,
        "note": "安静时段内跳过主动检测，统计保持不变" if quiet else "",
        "describe": mh.describe(),
    })


@router.post("/admin/api/model-pool/capabilities")
async def admin_pool_capabilities(request: Request):
    """探测资源池模型能力（图像/音频），结果按 (模型, 供应商) 缓存。

    body: {"model": "m", "cid": "c", "force": false, "persist": true}
    只在首次加入模型或显式「重测能力」时由页面调用；
    模型可用性检测不会走这里。persist=true 时只把该模型的 capabilities
    写回磁盘（不动页面其它未保存草稿），刷新页面后仍在。
    返回 {ok, capabilities, results, cached, persisted, detail}。
    """
    _require_admin(request)
    try:
        data = json.loads((await request.body()).decode("utf-8") or b"{}")
    except Exception:
        raise HTTPException(status_code=400, detail="非法的 JSON 请求体")
    model = str(data.get("model") or "").strip()
    if not model:
        raise HTTPException(status_code=400, detail="缺少 model")
    pool = request.app.state.pool
    cid = str(data.get("cid") or "").strip()
    if not cid:
        cid = next(iter(pool.pool_providers_for(model) or []), "")
    adapter = pool.by_id(cid) if cid else None
    if adapter is None:
        raise HTTPException(status_code=404, detail="未找到可用供应商 %r" % cid)
    if not adapter.supports_model(model):
        return JSONResponse({"ok": False, "capabilities": ["text"],
                             "detail": "通道 %r 不支持模型 %r" % (cid, model)})
    result = CAPABILITY_PROBE.detect(adapter, model, cid,
                                     force=bool(data.get("force")))
    # 探测结果立即落盘，避免「重测完刷新就没了」。以磁盘配置为准，只改这一个
    # 模型在默认池和所有虚拟池里的条目，不覆盖页面其它草稿。
    if result.get("ok") and data.get("persist"):
        try:
            from app import load_config
            path = request.app.state.config_path
            disk_cfg = load_config(path) or request.app.state.config
            targets = model_metadata_targets(disk_cfg, model)
            for target in targets:
                target["capabilities"] = list(result["capabilities"])
                if result.get("image_data_uri") is not None:
                    target["image_data_uri"] = bool(result["image_data_uri"])
            if targets:
                cfg, errors, _ = validate_config(disk_cfg, old_cfg=disk_cfg)
                if errors:
                    result["persist_error"] = "；".join(errors[:3])
                else:
                    save_config(merge_secrets(cfg, disk_cfg), path)
                    request.app.state.apply_config(cfg, app=request.app)
                    result["persisted"] = True
            else:
                result["persist_error"] = "模型未在资源池或虚拟池中登记"
        except Exception as e:  # noqa: BLE001
            result["persist_error"] = "写回配置失败：%s" % str(e)[:120]
    return JSONResponse(result)


@router.post("/admin/api/model-pool/context-probe")
async def admin_pool_context_probe(request: Request):
    """实测 (模型, 供应商) 的上下文窗口，并把结果写回资源池配置。

    body: {"model": "m", "cid": "c", "force": true}
    cid 留空时取该模型在池内的第一个供应商。force=false 且 1 小时内有记录时
    直接回缓存。实测请求直接从适配器打上游，不进统计、不进请求历史、不触发熔断。
    """
    _require_admin(request)
    try:
        data = json.loads((await request.body()).decode("utf-8") or b"{}")
    except Exception:
        raise HTTPException(status_code=400, detail="非法的 JSON 请求体")
    model = str(data.get("model") or "").strip()
    if not model:
        raise HTTPException(status_code=400, detail="缺少 model")
    pool = request.app.state.pool
    cid = str(data.get("cid") or "").strip()
    if not cid:
        cid = next((c for c in (pool.pool_providers_for(model) or [])
                    if pool.by_id(c) is not None), "")
    adapter = pool.by_id(cid) if cid else None
    if adapter is None:
        raise HTTPException(status_code=404, detail="未找到可用供应商 %r" % cid)
    if not adapter.supports_model(model):
        return JSONResponse({"ok": False, "model": model, "cid": cid, "context": None,
                             "detail": "通道 %r 不支持模型 %r" % (cid, model)})

    force = bool(data.get("force", True))
    if not force:
        for entry in model_metadata_targets(request.app.state.config, model):
            probe = entry.get("context_probe") or {}
            checked = probe.get("checked_at") or 0
            if isinstance(checked, (int, float)) and time.time() - checked < 3600:
                return JSONResponse({"ok": probe.get("context") is not None,
                                     "model": model, "cid": cid,
                                     "context": probe.get("context"),
                                     "source": probe.get("source"),
                                     "method": probe.get("method"),
                                     "detail": probe.get("detail"),
                                     "checked_at": checked, "cached": True})
            break

    result = measure_context(adapter, model)
    result["cached"] = False
    # 以磁盘配置为准，只改这一个模型在默认池和所有虚拟池里的条目，
    # 不覆盖页面其它未保存草稿。
    try:
        from app import load_config
        path = request.app.state.config_path
        disk_cfg = load_config(path) or request.app.state.config
        targets = model_metadata_targets(disk_cfg, model)
        if targets:
            method = result.get("method") or ""
            source = (("provider-meta" if method == "provider-meta" else "preflight")
                      if result.get("ok") else "unmeasured")
            result["source"] = source
            probe = {
                "context": result.get("context"),
                "source": source,
                "method": method,
                "detail": result.get("detail") or "",
                "checked_at": result.get("checked_at"),
                "cid": cid,
            }
            for target in targets:
                target["context_probe"] = dict(probe)
                if result.get("ok"):
                    target["context_length"] = result["context"]
        if not targets:
            result["persist_error"] = "模型未在资源池或虚拟池中登记（先保存配置）"
        else:
            cfg, errors, _ = validate_config(disk_cfg, old_cfg=disk_cfg)
            if errors:
                result["persist_error"] = "；".join(errors[:3])
            else:
                save_config(merge_secrets(cfg, disk_cfg), path)
                request.app.state.apply_config(cfg, app=request.app)
                result["persisted"] = True
    except Exception as e:  # noqa: BLE001
        result["persist_error"] = "写回配置失败：%s" % str(e)[:120]
    return JSONResponse(result)


@router.post("/admin/api/guard/clear")
def admin_guard_clear(request: Request):
    _require_admin(request)
    pool = request.app.state.pool
    cleared = []
    for a in pool.adapters:
        if a.kind == "web":
            a.guard.clear_risk()
            cleared.append(a.cid)
    return JSONResponse({"ok": True, "cleared": cleared})


@router.post("/admin/api/affinity/clear")
def admin_affinity_clear(request: Request):
    _require_admin(request)
    pool = request.app.state.pool
    pool._affinity.clear()
    return JSONResponse({"ok": True})


@router.post("/admin/api/breaker/reset")
def admin_breaker_reset(request: Request):
    """手动复位所有熔断器（通道恢复后提前放行）。"""
    _require_admin(request)
    pool = request.app.state.pool
    for b in pool._breakers.values():
        b.record_success()
    return JSONResponse({"ok": True})


@router.post("/admin/api/stats/reset")
async def admin_stats_reset(request: Request):
    """重置性能统计：真实调用、模型健康度、供应商探测。

    硬规矩：token 统计永不重置——本次与历史 token 全部保留；请求历史
    （recent_buffer）同样保留，除非显式传 {"keep_recent": false}。
    也不动熔断、风控冷却、会话亲和、能力标签与模型启停——它们各有独立入口，
    混在一起清会让「谁把通道放行了」变得不可追溯。
    """
    _require_admin(request)
    try:
        data = json.loads((await request.body()).decode("utf-8") or b"{}")
    except Exception:
        data = {}
    keep_recent = bool(data.get("keep_recent", True))
    pool = request.app.state.pool
    mh = getattr(request.app.state, "model_health", None)
    hm = pool.health_monitor

    for a in pool.adapters:
        a.reset_stats()
    if mh is not None:
        mh.reset_all()
    if hm is not None:
        hm.reset_stats()
    ranker = getattr(pool, "dynamic_ranker", None)
    if ranker is not None:
        ranker.reset()  # 清排序冷却/轮转，下一轮按新样本重排
    recent = getattr(request.app.state, "recent_buffer", None)
    if not keep_recent and recent is not None and hasattr(recent, "clear"):
        recent.clear()
    # token 统计（本次 + 历史账本）永不重置：性能重置不得触碰 token 数据。
    return JSONResponse({
        "ok": True,
        "cleared": {
            "adapters": len(pool.adapters),
            "model_health": mh is not None,
            "health_monitor": hm is not None,
            "recent_requests": not keep_recent and recent is not None,
        },
        "preserved": ["token_current", "token_history"]
                     + (["recent_requests"] if keep_recent else []),
    })


@router.post("/admin/api/zhanlu/sessions/{sid}/abort")
def admin_zhanlu_abort(sid: str, request: Request):
    """管理页「结束任务」：按完整 sid 结束一个未结束的 zhanlu 后台会话。

    只认登记表中的精确 sid（不做前缀/模糊/批量匹配），回调是注册时绑定的那个
    adapter.abort_session，即复用创建该会话的 zl serve 端口与口令。
    同步 def 让 FastAPI 放进线程池：abort 自带 5s 超时，不会阻塞事件循环。
    不触碰 token 统计、请求历史与任何配置。
    """
    _require_admin(request)
    if not sid.startswith("ses_"):
        raise HTTPException(status_code=400, detail="会话 ID 不合法")
    res = ACTIVE_SESSIONS.abort_sid(sid)
    if not res["found"]:
        raise HTTPException(status_code=404, detail="会话已结束或不存在，请刷新总览")
    if not res["ok"]:
        return JSONResponse({
            "ok": False, "sid": sid,
            "error": res.get("error") or "abort 未成功（会话可能已结束），请稍后刷新重试",
        })
    return JSONResponse({"ok": True, "sid": sid})
