"""
llm-api-pool 应用入口
====================
装配配置：加载配置（用户目录优先，兼容项目目录）-> 构建通道 -> 构建池子 -> 挂载 FastAPI。
启动前自检并打印通道拓扑。

支持管理页「配置热重载」：apply_config() 会在不重启进程的前提下重建池子、
刷新鉴权密钥与对外白名单（README 有说明哪些变更需要重启、哪些即时生效）。
"""
import asyncio
import json
import os
import sys
import threading
import time

from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
PROJECT_DIR = APP_DIR.parent  # 项目根目录（config.json 与 README 约定放这里）
sys.path.insert(0, str(APP_DIR))

from common import setup_logging, RecentBuffer  # noqa: E402
from config_paths import resolve_config_path, resolve_logs_dir  # noqa: E402
from config_editor import (normalize_legacy_kinds, KIND_SCHEMA)  # noqa: E402
from token_ledger import TokenLedger  # noqa: E402
from client_origin import OriginResolver  # noqa: E402
from pool import ChannelPool  # noqa: E402
from factory import build_adapters  # noqa: E402
from health_monitor import HealthMonitor  # noqa: E402
from model_health import ModelHealth  # noqa: E402
from dynamic_rank import DYNAMIC_RANKER  # noqa: E402
from quiet_gate import is_active as quiet_is_active  # noqa: E402

log, LOG_BUFFER = setup_logging()


def apply_reasoning_repair(cfg):
    """按 config.reasoning_repair.enabled 设置 official 适配器的补齐开关。

    诊断期默认关闭：故障可复现，rc_trace 才能配对取证；定案后改 true 即生效，
    热重载也走这里。用 import 模块改属性，避免 from-import 绑定旧值。
    """
    from adapters import official as _official
    _official.REASONING_REPAIR_ENABLED = bool(
        (cfg.get("reasoning_repair") or {}).get("enabled", False))
    return _official.REASONING_REPAIR_ENABLED
# 运行时日志统一放用户目录，项目目录旧 logs/ 只在迁移失败时兜底。
LOGS_DIR, LOGS_MIGRATE_NOTE = resolve_logs_dir(PROJECT_DIR)
if LOGS_MIGRATE_NOTE:
    log.info(LOGS_MIGRATE_NOTE)
# 最近请求记录（管理页展示）：落盘到 logs/，重启后自动续上。
RECENT_BUFFER = RecentBuffer(path=LOGS_DIR / "recent_requests.json")
# Token 历史累计账本：只记 token，与 pool 解耦，热重载/重启都不清零。
TOKEN_LEDGER = TokenLedger(path=LOGS_DIR / "token_ledger.json")
STARTED_AT = time.time()

CONFIG_PATH, CONFIG_MIGRATE_NOTE = resolve_config_path(PROJECT_DIR)
# 管理页保存、网关封禁回写都走这个路径；旧项目目录配置只在迁移失败时兜底。
if CONFIG_MIGRATE_NOTE:
    log.info(CONFIG_MIGRATE_NOTE)

# ---------------------------------------------------------------- 配置


def load_config(path=CONFIG_PATH):
    with open(path, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    # 旧配置 kind 迁移（zhanlu1 -> zhanlu）。
    if isinstance(cfg, dict):
        cfg, changed = normalize_legacy_kinds(cfg)
        if changed:
            log.info("配置 kind 已迁移（直连=zhanlu），下次保存配置时写回 kind_schema=%s",
                     KIND_SCHEMA)
    return cfg


def load_config_safe(path=CONFIG_PATH):
    """配置坏了也别让服务起不来：返回 (config, 错误信息)。"""
    try:
        return load_config(path), ""
    except Exception as e:
        return {}, str(e)


def _migrate_config_file(path):
    """启动时把磁盘上的旧 kind（zhanlu1）迁移成直连 zhanlu 并写回。

    仅当确有旧 kind 时才写盘（save_config 自带 .bak 备份）；
    有顶层 kind_schema=2 标记的配置直接跳过，幂等。
    """
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception:
        return False
    cfg, changed = normalize_legacy_kinds(raw)
    if not changed:
        return False
    try:
        from config_editor import save_config
        save_config(cfg, path)
        log.info("配置 kind 已迁移写盘：直连=zhanlu（kind_schema=%s）", KIND_SCHEMA)
        return True
    except Exception as exc:  # noqa: BLE001 - 写盘失败仍可继续用内存迁移结果启动
        log.warning("配置 kind 迁移写盘失败（已用内存迁移结果继续）：%r", exc)
        return False


_migrate_config_file(CONFIG_PATH)
CONFIG, CONFIG_ERR = load_config_safe()

HOST = CONFIG.get("host", "127.0.0.1")
PORT = int(CONFIG.get("port", 8090))
POOL_CFG = CONFIG.get("pool", {}) or {}

API_KEYS = set(CONFIG.get("keys") or [])
REQUIRE_KEY = bool(CONFIG.get("require_key", not API_KEYS))  # 默认：有 keys 才要求
# 对外暴露面：非本机访问只允许这些路径前缀（公网部署时防 /admin 泄漏）
PUBLIC_PREFIXES = tuple(CONFIG.get("public_prefixes") or ("/v1/", "/healthz"))

# ---------------------------------------------------------------- 通道与池子


# 可达性监测器（在首次 build_channel_pool 之后实例化，再由下面回填给池子）。
# get_pool 回调始终读当前 app 的池子，配置热重载后无需重建线程。
HEALTH_MONITOR = None
MODEL_HEALTH = None
APP = None


def build_channel_pool(config):
    adapters = build_adapters(config)
    pool_cfg = config.get("pool", {}) or {}
    pool = ChannelPool(
        adapters,
        fail_threshold=int(pool_cfg.get("fail_threshold", 3)),
        cooldown=int(pool_cfg.get("cooldown", 300)),
        half_open_probes=int(pool_cfg.get("half_open_probes", 1)),
        affinity_window=float(pool_cfg.get("affinity_window", 15)),
        prefer_official=bool(pool_cfg.get("prefer_official", False)),
        same_channel_retries=int(pool_cfg.get("same_channel_retries", 1)),
        model_pool=config.get("model_pool") or [],
        auto_router_config=config.get("auto_router"),
        auto_pools_config=config.get("auto_pools"),
        health_monitor=HEALTH_MONITOR,
        model_health=MODEL_HEALTH,
        dynamic_ranker=DYNAMIC_RANKER,
    )
    return pool


def apply_config(cfg: dict, app=None):
    """热重载：用新配置重建池子并刷新模块级状态。

    不重启进程即可生效的：通道增删改/优先级/启停、pool 参数、keys、
    require_key、public_prefixes、host/port（仅当与原值不同时提示重启）。
    返回 {"restart_required": bool, "restart_reasons": [str]}。
    """
    global CONFIG, POOL_CFG, API_KEYS, REQUIRE_KEY, PUBLIC_PREFIXES, HOST, PORT

    restart_required = False
    restart_reasons = []

    new_host = cfg.get("host", "127.0.0.1")
    new_port = int(cfg.get("port", 8090))
    if new_host != HOST or new_port != PORT:
        restart_required = True
        restart_reasons.append("host/port 变更（%s:%s -> %s:%s），需重启进程生效"
                               % (HOST, PORT, new_host, new_port))

    global POOL
    old_pool = POOL
    POOL = build_channel_pool(cfg)
    # 整池重建会丢失 adapter 的当次调用统计/熔断/会话亲和；迁回来，
    # 保证只有进程冷启动才清零这些计数（历史 token 与最近请求是独立落盘对象）。
    POOL.carry_over(old_pool)
    # 旧池 adapter 被 atexit 注册的 _cleanup 强引用钉住（__del__ 不触发），
    # 其懒启动的 zl.exe serve 会一直活到进程退出；carry_over 用完即显式回收。
    # 只有带 close() 的适配器需要，普通适配器直接交给 GC。
    for a in getattr(old_pool, "adapters", None) or []:
        dispose = getattr(a, "close", None)
        if callable(dispose):
            try:
                dispose()
            except Exception as exc:
                log.warning("旧通道 %s 资源回收失败：%r", getattr(a, "cid", "?"), exc)
    apply_reasoning_repair(cfg)
    if HEALTH_MONITOR is not None:
        HEALTH_MONITOR.update_config(cfg.get("health_check"))
    if MODEL_HEALTH is not None:
        MODEL_HEALTH.update_config(cfg.get("model_health"))
        MODEL_HEALTH.judge_all()  # 新的阈值立刻重判，不等下一轮清单核对
    DYNAMIC_RANKER.update_config(cfg.get("dynamic_sort"))
    DYNAMIC_RANKER.reset()  # 阈值改了就立刻按新口径重排，不吃旧冷却

    CONFIG = cfg
    POOL_CFG = cfg.get("pool", {}) or {}
    API_KEYS = set(cfg.get("keys") or [])
    REQUIRE_KEY = bool(cfg.get("require_key", not API_KEYS))
    PUBLIC_PREFIXES = tuple(cfg.get("public_prefixes") or ("/v1/", "/healthz"))
    HOST = new_host
    PORT = new_port

    # 路由层从 app.state.pool 取池子（build_chain / record_* / snapshot 都在用），
    # 必须把新池子同时回填到所有已挂载的 app 实例，否则热重载只改模块变量不生效。
    if app is not None:
        app.state.pool = POOL
        app.state.config = cfg

    log.info("配置热重载完成：%d 个通道 | %d 个 API key | 需要重启=%s",
             len(POOL.adapters), len(API_KEYS), restart_required)
    print_topology()
    return {"restart_required": restart_required, "restart_reasons": restart_reasons}


POOL = build_channel_pool(CONFIG)
apply_reasoning_repair(CONFIG)  # 诊断期默认关；定案后配置打开


def _current_pool():
    return APP.state.pool if APP is not None else POOL


def _current_config():
    return APP.state.config if APP is not None else CONFIG


def _is_quiet():
    """安静时段现读配置，热重载后立即生效，不用重启线程。"""
    return quiet_is_active(_current_config())


HEALTH_MONITOR = HealthMonitor(CONFIG.get("health_check"),
                               get_pool=_current_pool, log=log, is_quiet=_is_quiet)
POOL.health_monitor = HEALTH_MONITOR

MODEL_HEALTH = ModelHealth(CONFIG.get("model_health"),
                           get_pool=_current_pool, get_config=_current_config, log=log,
                           is_quiet=_is_quiet)
POOL.model_health = MODEL_HEALTH

# 动态排序器：现读配置 + 安静时段回调，热重载不用重建实例。
DYNAMIC_RANKER.bind(get_config=_current_config, is_quiet=_is_quiet)
DYNAMIC_RANKER.update_config(CONFIG.get("dynamic_sort"))
POOL.dynamic_ranker = DYNAMIC_RANKER


def print_topology():
    log.info("通道池拓扑（按优先级）：")
    for a in POOL.adapters:
        lock = POOL.is_open(a.cid)
        log.info("  [%s] %s (priority=%s) %s",
                 "熔断" if lock else "可用", a.name, a.priority,
                 "LAST_ERR: %s" % a.stats()["last_error"] if a.stats()["last_error"] else "")


print_topology()


# ---------------------------------------------------------------- FastAPI


async def _loop_lag_watch():
    """事件循环卡顿探针：>0.5s 时把当前线程最内层调用栈打进日志，定位 healthz 偶发超时。

    必须打印最内层帧：format_stack(frame, limit=20) 给的是最外层 20 帧（全是 uvicorn
    启动栈），卡在哪儿根本看不到。
    """
    loop = asyncio.get_running_loop()
    last = loop.time()
    while True:
        await asyncio.sleep(0.25)
        now = loop.time()
        lag = now - last
        if lag > 0.5:
            import traceback
            frame = sys._current_frames().get(threading.get_ident())
            if frame:
                frames = traceback.format_stack(frame)
                stack = "（最内层 %d/%d 帧）\n%s" % (
                    min(len(frames), 25), len(frames), "".join(frames[-25:]))
            else:
                stack = "（无栈）"
            log.warning("事件循环卡顿 %.2fs: %s", lag, stack)
        last = now


def create_app():
    global APP
    from fastapi import FastAPI
    from routes import router as api_router
    from admin_routes import router as admin_router

    app = FastAPI(title="LLM API Pool", version="1.0.0",
                  docs_url=None, redoc_url=None, openapi_url=None)
    APP = app

    @app.on_event("startup")
    def _start_health_monitor():
        if HEALTH_MONITOR is not None:
            HEALTH_MONITOR.start()
        if MODEL_HEALTH is not None:
            MODEL_HEALTH.start()
        # 元数据预热：/healthz→list_models 与请求主链→supports_model 不再
        # 同步联网（缓存过期时后台刷新，避免 healthz 卡超时触发托盘自愈重启）。
        # 这里后台拉一次，让新模型在启动后即进入静态表之外的发现缓存。
        for a in (POOL.adapters if POOL else []):
            if getattr(a, "kind", "") == "zhanlu":
                threading.Thread(target=a.provider_meta, daemon=True).start()
        app.state.lag_task = asyncio.create_task(_loop_lag_watch())

    @app.on_event("shutdown")
    def _stop_health_monitor():
        if HEALTH_MONITOR is not None:
            HEALTH_MONITOR.stop()
        if MODEL_HEALTH is not None:
            MODEL_HEALTH.stop()
        task = getattr(app.state, "lag_task", None)
        if task is not None and not task.done():
            task.cancel()

    app.state.pool = POOL
    app.state.config_path = CONFIG_PATH
    app.state.config = CONFIG
    app.state.log_buffer = LOG_BUFFER
    app.state.recent_buffer = RECENT_BUFFER
    app.state.token_ledger = TOKEN_LEDGER
    app.state.origin_resolver = OriginResolver()
    app.state.started_at = STARTED_AT
    app.state.apply_config = apply_config
    app.state.health_monitor = HEALTH_MONITOR
    app.state.model_health = MODEL_HEALTH
    app.state.dynamic_ranker = DYNAMIC_RANKER
    app.include_router(api_router)
    app.include_router(admin_router)

    @app.middleware("http")
    async def network_guard(request, call_next):
        """来源网段白名单；白名单外一律 404。

        白名单内（回环 + 100.64.0.0/28 等）可访问所有路径：
        /admin 由登录态保护，/v1 由 API key 保护。
        public_prefixes 保留兼容，不再作为路径拦截（网段白名单已是硬边界）。
        """
        from admin_auth import client_in_networks, list_networks
        host = request.client.host if request.client else ""
        if not client_in_networks(host, list_networks(request.app.state.config)):
            # 被拒的请求到不了业务路由，记一行到管理页日志，避免「404 但日志空白」。
            # 注意：这里看到的 host 可能已被 uvicorn 的 X-Forwarded-For 改写，
            # 启动参数必须带 --no-proxy-headers（见 tray.py / start.bat）。
            log.warning("网段白名单拒绝 %s %s（来源 %s，请检查 listen_networks 或 X-Forwarded-For）",
                        request.method, request.url.path, host)
            from fastapi.responses import JSONResponse
            return JSONResponse(status_code=404, content={"detail": "Not Found"})
        return await call_next(request)

    return app


app = create_app()
