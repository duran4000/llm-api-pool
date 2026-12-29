"""
配置校验 / 密钥合并 / 原子写回
============================
管理页做配置热编辑时的后端支撑：
  - validate_config(): 结构校验 + 数字类型 coercion + 规范化，绝不让坏配置写盘
  - merge_secrets(): 前端回传的敏感字段若为「空」或「掩码」，用旧值补回，
    保证页面保存不会把密钥抹成空串
  - save_config(): 临时文件 + os.replace 原子写（附带 .bak 备份），避免写一半损坏
  - mask_config(): 输出给管理页的脱敏视图
"""
import copy
import json
import os
import re
import shutil
import tempfile
from pathlib import Path

CHANNEL_KINDS = ("web", "official", "mobilework", "zhanlu_kilo", "zhanlu")
# 内置通道：允许改名（id / name），但不允许删除或更换类型。
# 按 kind 判定而非固定 id，改名后保护依然生效。
# 2026-12-15 加入 zhanlu：与 mobilework 同属本地 CLI 内置接入，删掉后
# 管理页无法重建（zl_path/agent/variant 等专属字段没有新增通道入口）。
PROTECTED_KINDS = ("web", "mobilework", "zhanlu_kilo", "zhanlu")
KIND_LABEL = {"web": "DeepSeek 网页桥接", "official": "官方 API",
              "mobilework": "MobileWork 本地代理",
              "zhanlu_kilo": "Zhanlu 本地 Kilo CLI 桥接",
              "zhanlu": "Zhanlu 上游直连"}
# 资源池模型能力。text 是所有 chat 模型的基础能力，其余靠实测或显式配置。
MODEL_CAPABILITIES = ("text", "image", "audio", "video")

ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,64}$")

from auto_router import (DEFAULT_AFFINITY_WINDOW, DEFAULT_ID,  # noqa: E402
                         ROTATION_SCOPES, STRATEGIES)
from health_monitor import DEFAULT_CONFIG as HEALTH_DEFAULT  # noqa: E402
from model_health import DEFAULT_CONFIG as MODEL_HEALTH_DEFAULT  # noqa: E402
from dynamic_rank import normalize_config as normalize_dynamic_sort  # noqa: E402
from dynamic_rank import normalize_preferred  # noqa: E402
from quiet_gate import DEFAULT_CONFIG as QUIET_DEFAULT  # noqa: E402
from quiet_gate import normalize_config as normalize_quiet  # noqa: E402

_MASK_CHAR = "…"

# 每类通道的默认超时（秒）
_DEFAULT_TIMEOUT = {"web": 180.0, "official": 120.0, "mobilework": 600.0,
                    "zhanlu_kilo": 90.0, "zhanlu": 120.0}

# 2026-12-17 kind 彻底统一：旧 kind -> 新 kind。
# 旧配置里 Kilo 桥接叫 `zhanlu`、直连叫 `zhanlu1`；现在分别是 `zhanlu_kilo` / `zhanlu`。
# 因为新旧命名在 `zhanlu` 上撞名，迁移用顶层 kind_schema 版本标记判定是否已迁移过，
# 不靠推断，避免把新配置的直连（kind=zhanlu）二次误迁成 zhanlu_kilo。
_LEGACY_KIND = {"zhanlu": "zhanlu_kilo", "zhanlu1": "zhanlu"}
KIND_SCHEMA = 2


def normalize_legacy_kinds(cfg):
    """把旧配置的 kind 迁移到新命名；返回 (cfg, changed)。

    只就地改 channels[i].kind，其它字段一律保留。幂等：kind_schema>=2 的配置直接跳过。
    没有旧 kind 时零开销。
    """
    if not isinstance(cfg, dict):
        return cfg, False
    if cfg.get("kind_schema") == KIND_SCHEMA:
        return cfg, False
    changed = False
    for ch in (cfg.get("channels") or []):
        if not isinstance(ch, dict):
            continue
        k = str(ch.get("kind") or "").strip().lower()
        nk = _LEGACY_KIND.get(k)
        if nk and nk != k:
            ch["kind"] = nk
            changed = True
    if changed:
        cfg["kind_schema"] = KIND_SCHEMA
    return cfg, changed


def _coerce_int(value, default, name, errors, minimum=None):
    if value is None or value == "":
        return default
    try:
        v = int(value)
    except (TypeError, ValueError):
        errors.append("%s 必须是整数" % name)
        return default
    if minimum is not None and v < minimum:
        errors.append("%s 不能小于 %d" % (name, minimum))
        return default
    return v


def _coerce_float(value, default, name, errors, minimum=None):
    if value is None or value == "":
        return default
    try:
        v = float(value)
    except (TypeError, ValueError):
        errors.append("%s 必须是数字" % name)
        return default
    if minimum is not None and v < minimum:
        errors.append("%s 不能小于 %s" % (name, minimum))
        return default
    return v


def _coerce_bool(value, default=True):
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on", "y", "是")
    return default


def _is_empty_or_masked(v):
    if v is None:
        return True
    if isinstance(v, str):
        # _mask() 对短值全掩成 "•"，长值前后保留并用 "…"；两种都要识别，
        # 否则管理页保存会把掩码串当真实密钥写回磁盘（顶层 keys 尤其致命）。
        return not v.strip() or _MASK_CHAR in v or "•" in v
    return False


def _mask(text, keep=6):
    if not text:
        return ""
    if len(text) <= keep * 2:
        # 过短的值（如密码）看不出前后缀规律，全掩
        return "•" * len(text)
    return text[:keep] + "…" + text[-4:]


# ---------------------------------------------------------------- 校验


def _validate_account(ch, item, errors, warnings, name, allow_empty_password=False):
    acc = ch.get("account")
    if acc is None:
        item["account"] = {}
        return
    if not isinstance(acc, dict):
        errors.append("%s 的 account 必须是对象" % name)
        item["account"] = {}
        return
    out = {}
    for k in ("mobile", "email", "password", "token", "device_id"):
        if acc.get(k) is not None:
            out[k] = str(acc[k])
    if not (out.get("mobile") or out.get("email")):
        errors.append("%s：web 账号需要至少填 mobile 或 email" % name)
    if not out.get("password"):
        if allow_empty_password:
            warnings.append("%s：密码留空，将沿用已保存值" % name)
        else:
            errors.append("%s：请填写密码（或留空以沿用当前已保存密码）" % name)
    item["account"] = out


def _validate_guard(ch, item, errors, name):
    guard = ch.get("guard")
    if guard is None:
        item["guard"] = {}
        return
    if not isinstance(guard, dict):
        errors.append("%s 的 guard 必须是对象" % name)
        item["guard"] = {}
        return
    g = {"enabled": _coerce_bool(guard.get("enabled", True))}
    for k in ("min_interval", "upload_interval", "jitter_ratio", "risk_cooldown"):
        if guard.get(k) is not None:
            g[k] = _coerce_float(guard.get(k), 10.0, "%s.guard.%s" % (name, k), errors, minimum=0)
    for k in ("max_per_hour", "max_per_day", "prompt_budget"):
        if guard.get(k) is not None:
            g[k] = _coerce_int(guard.get(k), 0, "%s.guard.%s" % (name, k), errors, minimum=0)
    for k in ("muted_until", "muted_reason"):
        if guard.get(k) is not None:
            g[k] = guard[k]
    item["guard"] = g


def _validate_channel(ch, errors, warnings, old_cfg=None):
    name = "channels[?]"
    if not isinstance(ch, dict):
        errors.append("通道必须是 JSON 对象")
        return None
    cid = str(ch.get("id") or "").strip()
    name = "通道 %s" % (cid or "?")
    if not ID_RE.match(cid or ""):
        errors.append("%s：id 不合法（仅允许字母/数字/下划线/中划线，1-64 字符）" % name)
        return None
    kind = str(ch.get("kind") or "").strip().lower()
    if kind not in CHANNEL_KINDS:
        errors.append("%s：未知类型 %r（支持：%s）" % (name, kind, "/".join(CHANNEL_KINDS)))
        return None

    item = dict(ch)  # 保留未知字段（如 headers/models 扩展）
    item["id"] = cid
    item["kind"] = kind
    item["name"] = str(ch.get("name") or "").strip() or ("通道 " + cid)
    item["priority"] = _coerce_int(ch.get("priority"), 10, "%s.priority" % name, errors, minimum=1)
    item["enabled"] = _coerce_bool(ch.get("enabled", True))
    item["timeout"] = _coerce_float(
        ch.get("timeout"), _DEFAULT_TIMEOUT.get(kind, 120.0),
        "%s.timeout" % name, errors, minimum=1)

    if kind == "web":
        allow_empty = bool(old_cfg is not None and any(
            c.get("kind") == "web" and (c.get("account") or {}).get("password")
            for c in (old_cfg.get("channels") or [])))
        _validate_account(ch, item, errors, warnings, name, allow_empty)
        _validate_guard(ch, item, errors, name)
    elif kind == "official":
        if ch.get("api_key") is not None and str(ch.get("api_key") or "").strip() == "":
            warnings.append("%s：official api_key 为空，将沿用已保存值（若为新通道请填写）" % name)
        if not ch.get("base_url"):
            item["base_url"] = "https://api.deepseek.com/v1"
    elif kind == "mobilework":
        if not ch.get("port_file"):
            item["port_file"] = "~/.mobilework/model-proxy-port"
    elif kind == "zhanlu_kilo":
        if not ch.get("zl_path"):
            item["zl_path"] = ""
        # 旧版「模型名前缀」字段已废弃，保存时顺手清掉残留，避免死灰复燃。
        item.pop("name_prefix", None)
        # POST /session/{id}/message 是长轮询，不能用普通 timeout 判失败。
        item["long_task_timeout"] = _coerce_float(
            ch.get("long_task_timeout"), 86400.0,
            "%s.long_task_timeout" % name, errors, minimum=1)
        # 「停止后继续」时自动清理同一对话的旧后台任务（严格前缀匹配、唯一候选
        # 才 abort，绝不误杀其他对话）。默认开；关掉则恢复纯被动等 TCP 断开。
        item["auto_abort_stale"] = _coerce_bool(ch.get("auto_abort_stale", True))
        # Trae 云端会原样重放静默 round（实测 ~300s 一档）。默认开：逐字相同的
        # 请求且已有足够年长的唯一活跃会话时，只拒绝这次重放、不建新任务。
        item["dedupe_replay"] = _coerce_bool(ch.get("dedupe_replay", True))
        # 静默期推有效 data: 帧的间隔（秒），远小于 300s 看门狗；0 关闭。
        item["silent_keepalive_sec"] = _coerce_float(
            ch.get("silent_keepalive_sec"), 60.0,
            "%s.silent_keepalive_sec" % name, errors, minimum=0)
        # 进度双通道：Trae 已能把 reasoning_content 渲染成可折叠思考块，默认关，
        # 避免同一段进度在正文重复出现；需要旧的多行正文显示时切回 true。
        item["progress_as_content"] = _coerce_bool(
            ch.get("progress_as_content", False), default=False)
        # 打字机速率（字/秒，0 关闭）：只改本地 SSE 分帧节奏，不改内容/token。
        # 与 ZhanluKiloAdapter.DEFAULT_TYPEWRITER_CPS 一致。
        item["typewriter_cps"] = _coerce_float(
            ch.get("typewriter_cps"), 45.0,
            "%s.typewriter_cps" % name, errors, minimum=0)
    elif kind == "zhanlu":
        # 直连通道：用本机已登录凭据自签 DPoP 直连 aigateway，标准 OpenAI 响应。
        # 网关地址留空用默认；模型表沿用已保存配置，不在此处改。
        if ch.get("gateway"):
            item["gateway"] = str(ch.get("gateway")).strip().rstrip("/")
        warnings.append(
            "%s：直连通道会自签 DPoP 模拟官方客户端，可能违反服务条款；"
            "请仅作为主用，勿与 zhanlu-kilo 通道/官方客户端并发（refreshToken 会互踢）。" % name)
    return item


def _validate_model_pool(raw_mp, channel_ids, errors, warnings):
    """资源池：模型 -> 提供者顺序。顺序即展示顺序与路由优先顺序。"""
    if raw_mp is None:
        return []
    if not isinstance(raw_mp, list):
        errors.append("model_pool 必须是数组")
        return []
    out, seen = [], set()
    for i, item in enumerate(raw_mp):
        if not isinstance(item, dict):
            errors.append("model_pool[%d] 必须是对象" % i)
            continue
        mid = str(item.get("id") or "").strip()
        if not mid:
            errors.append("model_pool[%d] 缺少 id" % i)
            continue
        if mid in seen:
            warnings.append("资源池模型 %r 重复，已忽略后一条" % mid)
            continue
        seen.add(mid)
        providers = item.get("providers") or []
        if not isinstance(providers, list):
            errors.append("资源池模型 %r 的 providers 必须是数组" % mid)
            providers = []
        clean_providers, seen_p = [], set()
        for cid in providers:
            cid = str(cid).strip()
            if not cid or cid in seen_p:
                continue
            if cid not in channel_ids:
                errors.append("资源池模型 %r 引用了未知通道 %r" % (mid, cid))
                continue
            clean_providers.append(cid)
            seen_p.add(cid)
        # capabilities：auto-router 按请求实际模态跳过不支持的模型。
        # 兼容旧的 multimodal 布尔：true -> text+image，false/缺省 -> text。
        raw_caps = item.get("capabilities")
        if raw_caps is None and "multimodal" in item:
            raw_caps = ["text", "image"] if _coerce_bool(
                item.get("multimodal"), False) else ["text"]
        if isinstance(raw_caps, str):
            raw_caps = re.split(r"[,，\s]+", raw_caps.strip())
        caps = []
        for c in (raw_caps if isinstance(raw_caps, list) else []):
            name = str(c).strip().lower()
            if not name:
                continue
            if name in MODEL_CAPABILITIES:
                if name not in caps:
                    caps.append(name)
            else:
                warnings.append("资源池模型 %r 的能力 %r 无法识别，已忽略" % (mid, c))
        if raw_caps not in (None, "", []) and not isinstance(raw_caps, (list, str)):
            warnings.append("资源池模型 %r 的 capabilities 必须是数组" % mid)
        if "text" not in caps:
            caps.insert(0, "text")  # chat 模型默认都有文本能力
        entry = {"id": mid, "providers": clean_providers,
                 "enabled": _coerce_bool(item.get("enabled", True), True),
                 "capabilities": caps}
        # image_data_uri=false：该模型只收 http(s) 图片 URL，不收内联 data URI
        if "image_data_uri" in item:
            entry["image_data_uri"] = _coerce_bool(
                item.get("image_data_uri"), True)
        # 上下文实测结果：数值来自上游报错解析，不是手写估算；随配置落盘，
        # 避免「测完刷新就没了」。坏数据只警告，不把配置写坏。
        if "context_length" in item:
            try:
                ctx = int(item.get("context_length"))
                if 1024 <= ctx <= 50_000_000:
                    entry["context_length"] = ctx
                else:
                    warnings.append("资源池模型 %r 的 context_length 超出合理范围，已忽略" % mid)
            except (TypeError, ValueError):
                warnings.append("资源池模型 %r 的 context_length 不是整数，已忽略" % mid)
        probe = item.get("context_probe")
        if isinstance(probe, dict):
            clean = {}
            raw_ctx = probe.get("context")
            if raw_ctx not in (None, ""):
                try:
                    c = int(raw_ctx)
                    if 1024 <= c <= 50_000_000:
                        clean["context"] = c
                except (TypeError, ValueError):
                    pass
            clean["source"] = str(probe.get("source") or "")[:60]
            clean["method"] = str(probe.get("method") or "")[:60]
            clean["detail"] = str(probe.get("detail") or "")[:300]
            try:
                clean["checked_at"] = float(probe.get("checked_at") or 0)
            except (TypeError, ValueError):
                clean["checked_at"] = 0.0
            clean["cid"] = str(probe.get("cid") or "")[:80]
            entry["context_probe"] = clean
        out.append(entry)
    return out


def _clean_virtual_meta(item, label, warnings):
    """虚拟池候选项的展示元数据（能力/上下文），口径与 model_pool 一致。

    这些字段既给管理页渲染标签，也被选路当作模态判据（ChannelPool 的
    model_capabilities / model_supports_data_uri_image 会合并各候选的值）；
    不随配置落盘的话，自定义池里登记、但没进 auto-router 池的模型一保存
    就丢掉「图形 / 实测窗口」标签。
    """
    out = {}
    raw_caps = item.get("capabilities")
    if raw_caps is None and "multimodal" in item:
        raw_caps = ["text", "image"] if _coerce_bool(
            item.get("multimodal"), False) else ["text"]
    if isinstance(raw_caps, str):
        raw_caps = re.split(r"[,，\s]+", raw_caps.strip())
    caps = []
    for c in (raw_caps if isinstance(raw_caps, list) else []):
        name = str(c).strip().lower()
        if not name:
            continue
        if name in MODEL_CAPABILITIES:
            if name not in caps:
                caps.append(name)
        else:
            warnings.append("%s 的能力 %r 无法识别，已忽略" % (label, c))
    if raw_caps not in (None, "", []) and not isinstance(raw_caps, (list, str)):
        warnings.append("%s 的 capabilities 必须是数组" % label)
    if "text" not in caps:
        caps.insert(0, "text")
    if "capabilities" in item or "multimodal" in item:
        out["capabilities"] = caps
    if "image_data_uri" in item:
        out["image_data_uri"] = _coerce_bool(item.get("image_data_uri"), True)
    if "context_length" in item:
        try:
            ctx = int(item.get("context_length"))
        except (TypeError, ValueError):
            warnings.append("%s 的 context_length 不是整数，已忽略" % label)
        else:
            if 1024 <= ctx <= 50_000_000:
                out["context_length"] = ctx
            else:
                warnings.append("%s 的 context_length 超出合理范围，已忽略" % label)
    probe = item.get("context_probe")
    if isinstance(probe, dict):
        p = {}
        if probe.get("context") is not None:
            try:
                p["context"] = int(probe["context"])
            except (TypeError, ValueError):
                pass
        for key in ("source", "method", "detail", "cid"):
            if key in probe:
                p[key] = str(probe.get(key) or "")[:200]
        if probe.get("checked_at") is not None:
            try:
                p["checked_at"] = float(probe["checked_at"])
            except (TypeError, ValueError):
                pass
        if p:
            out["context_probe"] = p
    return out


def model_metadata_targets(cfg, model):
    """配置里所有代表该模型的条目：auto-router 池 + 内置/自定义虚拟池候选项。

    能力/上下文探测写回时一次改全，避免「模型只在自定义池里」时找不到落点。
    """
    targets = []
    for entry in (cfg.get("model_pool") or []):
        if isinstance(entry, dict) and str(entry.get("id") or "").strip() == model:
            targets.append(entry)
    pools = [cfg.get("auto_router")] + list(cfg.get("auto_pools") or [])
    for pool in pools:
        for cand in ((pool or {}).get("candidates") or []):
            if isinstance(cand, dict) and str(cand.get("model") or "").strip() == model:
                targets.append(cand)
    return targets


def _validate_virtual_pool(raw, label, channel_ids, pool_ids, reserved_ids,
                           errors, warnings, default_id, required=False):
    """单个虚拟地址池的公共校验，内置 auto_router 与自定义 auto_pools 共用。

    label        错误信息前缀（auto_router / auto_pools[0]）
    reserved_ids 已被其它虚拟池占用的对外 id（含内置池），用于查重
    required     True 时 id 不能回落默认值（自定义池必须自己起名字）
    """
    default = {"enabled": False, "id": default_id, "strategy": "priority",
               "rotation_scope": "client", "affinity_window": DEFAULT_AFFINITY_WINDOW,
               "preferred_models": None, "candidates": []}
    if raw is None:
        return default
    if not isinstance(raw, dict):
        errors.append("%s 必须是对象" % label)
        return default

    mid = str(raw.get("id") or "").strip() if required else \
        (str(raw.get("id") or default_id).strip() or default_id)
    if not mid:
        errors.append("%s.id 不能为空" % label)
        mid = default_id
    if not ID_RE.match(mid):
        errors.append("%s.id 不合法（仅允许字母/数字/下划线/中划线，1-64 字符）" % label)
    if mid in pool_ids:
        errors.append("虚拟模型 id %r 与资源池里的真实模型重名，请使用另一个名字" % mid)
    if mid in reserved_ids:
        errors.append("虚拟模型 id %r 与另一个虚拟地址池重名" % mid)
    reserved_ids.add(mid)

    strategy = str(raw.get("strategy") or "priority").strip().lower()
    if strategy not in STRATEGIES:
        warnings.append("%s.strategy %r 无效，已回落到 priority" % (label, strategy))
        strategy = "priority"

    scope = str(raw.get("rotation_scope") or "client").strip().lower()
    if scope not in ROTATION_SCOPES:
        warnings.append("%s.rotation_scope %r 无效，已回落到 client" % (label, scope))
        scope = "client"

    candidates, seen = [], set()
    raw_candidates = raw.get("candidates")
    if raw_candidates is not None:
        if not isinstance(raw_candidates, list):
            errors.append("%s.candidates 必须是数组" % label)
            raw_candidates = []
        for i, item in enumerate(raw_candidates):
            if not isinstance(item, dict):
                errors.append("%s.candidates[%d] 必须是对象" % (label, i))
                continue
            model = str(item.get("model") or "").strip()
            if not model:
                errors.append("%s.candidates[%d] 缺少 model" % (label, i))
                continue
            if model in seen:
                warnings.append("虚拟池 %s 候选项 %r 重复，已忽略后一条" % (label, model))
                continue
            seen.add(model)
            provs, seen_p = [], set()
            raw_provs = item.get("providers") or []
            if not isinstance(raw_provs, list):
                errors.append("虚拟池 %s 候选项 %r 的 providers 必须是数组"
                              % (label, model))
                raw_provs = []
            for cid in raw_provs:
                cid = str(cid).strip()
                if not cid or cid in seen_p:
                    continue
                if cid not in channel_ids:
                    errors.append("虚拟池 %s 候选项 %r 引用了未知供应商 %r"
                                  % (label, model, cid))
                    continue
                provs.append(cid)
                seen_p.add(cid)
            cand = {"model": model, "providers": provs}
            # 候选勾选框：false = 留在池里但不参与选路（管理页保存时传布尔）。
            if "enabled" in item:
                cand["enabled"] = _coerce_bool(item.get("enabled", True), True)
            cand.update(_clean_virtual_meta(
                item, "虚拟池 %s 候选项 %r" % (label, model), warnings))
            candidates.append(cand)

    # 优先模型每池独立：缺省 None = 回退顶层 dynamic_sort.preferred_models（老配置行为），
    # 显式 [] = 该池不要用全局名单。两种写法都归一化成 模型 / 模型@供应商。
    preferred = None
    if "preferred_models" in raw and raw.get("preferred_models") is not None:
        preferred = normalize_preferred(raw.get("preferred_models"))
    return {"enabled": _coerce_bool(raw.get("enabled", True), True),
            "id": mid, "strategy": strategy, "rotation_scope": scope,
            "affinity_window": _coerce_float(raw.get("affinity_window"),
                                             DEFAULT_AFFINITY_WINDOW,
                                             "%s.affinity_window" % label,
                                             errors, minimum=0),
            "preferred_models": preferred,
            "candidates": candidates}


def _validate_auto_router(raw, channel_ids, pool_ids, reserved_ids,
                          errors, warnings):
    """内置虚拟 auto 模型。老配置没有这一段时保持关闭，避免改变既有行为。"""
    return _validate_virtual_pool(raw, "auto_router", channel_ids, pool_ids,
                                  reserved_ids, errors, warnings, DEFAULT_ID)


def _validate_auto_pools(raw, channel_ids, pool_ids, reserved_ids,
                         errors, warnings):
    """自定义虚拟地址池数组：每个池都是一个独立对外模型 ID，配置同 auto_router。"""
    if raw is None:
        return []
    if not isinstance(raw, list):
        errors.append("auto_pools 必须是数组")
        return []
    out = []
    for i, item in enumerate(raw):
        label = "auto_pools[%d]" % i
        pool = _validate_virtual_pool(item, label, channel_ids, pool_ids,
                                      reserved_ids, errors, warnings,
                                      "custom-pool-%d" % (i + 1), required=True)
        out.append(pool)
    return out


def _validate_health_check(raw, errors):
    """可达性监测配置。缺省时启用拦截，避免网络断了仍把坏供应商暴露给客户端。"""
    default = dict(HEALTH_DEFAULT)
    if raw is None:
        return default
    if not isinstance(raw, dict):
        errors.append("health_check 必须是对象")
        return default
    return {
        "enabled": _coerce_bool(raw.get("enabled", default["enabled"]),
                                default["enabled"]),
        "interval": _coerce_int(raw.get("interval"), default["interval"],
                                "health_check.interval", errors, minimum=10),
        "fail_threshold": _coerce_int(
            raw.get("fail_threshold"), default["fail_threshold"],
            "health_check.fail_threshold", errors, minimum=1),
        "ok_threshold": _coerce_int(
            raw.get("ok_threshold"), default["ok_threshold"],
            "health_check.ok_threshold", errors, minimum=1),
        "auto_disable": _coerce_bool(raw.get("auto_disable", default["auto_disable"]),
                                     default["auto_disable"]),
    }


def _validate_model_health(raw, errors):
    """模型级可用性检测配置。极小探测默认关闭（会花 token / 触发风控）。"""
    d = dict(MODEL_HEALTH_DEFAULT)
    if raw is None:
        return {
            "enabled": d["enabled"], "interval": d["interval"],
            "catalog_check": d["catalog_check"], "min_calls": d["min_calls"],
            "min_success_rate": d["min_success_rate"],
            "auto_disable_missing": d["auto_disable_missing"],
            "auto_disable_failing": d["auto_disable_failing"],
            "probe": dict(d["probe"]),
        }
    if not isinstance(raw, dict):
        errors.append("model_health 必须是对象")
        return {
            "enabled": d["enabled"], "interval": d["interval"],
            "catalog_check": d["catalog_check"], "min_calls": d["min_calls"],
            "min_success_rate": d["min_success_rate"],
            "auto_disable_missing": d["auto_disable_missing"],
            "auto_disable_failing": d["auto_disable_failing"],
            "probe": dict(d["probe"]),
        }
    probe_raw = raw.get("probe")
    if probe_raw is None:
        probe_raw = {}
    if not isinstance(probe_raw, dict):
        errors.append("model_health.probe 必须是对象")
        probe_raw = {}
    pd = dict(d["probe"])
    return {
        "enabled": _coerce_bool(raw.get("enabled", d["enabled"]), d["enabled"]),
        "interval": _coerce_int(raw.get("interval"), d["interval"],
                                "model_health.interval", errors, minimum=30),
        "catalog_check": _coerce_bool(raw.get("catalog_check", d["catalog_check"]),
                                      d["catalog_check"]),
        "min_calls": _coerce_int(raw.get("min_calls"), d["min_calls"],
                                 "model_health.min_calls", errors, minimum=1),
        "min_success_rate": min(1.0, _coerce_float(
            raw.get("min_success_rate"), d["min_success_rate"],
            "model_health.min_success_rate", errors, minimum=0.0)),
        "auto_disable_missing": _coerce_bool(
            raw.get("auto_disable_missing", d["auto_disable_missing"]),
            d["auto_disable_missing"]),
        "auto_disable_failing": _coerce_bool(
            raw.get("auto_disable_failing", d["auto_disable_failing"]),
            d["auto_disable_failing"]),
        "probe": {
            "enabled": _coerce_bool(probe_raw.get("enabled", pd["enabled"]),
                                    pd["enabled"]),
            "max_tokens": _coerce_int(probe_raw.get("max_tokens"), pd["max_tokens"],
                                      "model_health.probe.max_tokens", errors, minimum=1),
            "timeout": _coerce_int(probe_raw.get("timeout"), pd["timeout"],
                                   "model_health.probe.timeout", errors, minimum=1),
        },
    }


def _validate_anthropic_compat(raw, errors):
    """Anthropic 兼容层配置（给 Claude Code 用）。

    enabled 仅作展示/开关提示，`/v1/messages` 入口始终存在；default_model /
    model_aliases 决定 Claude Code 传来的模型名（claude-sonnet-4-5 等）落到
    本池哪个真实/虚拟模型。缺字段时保留旧值（同 reasoning_repair 口径）。
    """
    if raw is None:
        return None
    if not isinstance(raw, dict):
        errors.append("anthropic_compat 必须是对象")
        return None
    out = {}
    out["enabled"] = _coerce_bool(raw.get("enabled", True))
    out["default_model"] = str(raw.get("default_model") or "").strip()
    aliases = raw.get("model_aliases")
    clean = {}
    if isinstance(aliases, dict):
        for k, v in aliases.items():
            k = str(k or "").strip()
            v = str(v or "").strip()
            if k and v:
                clean[k] = v
    elif aliases is not None:
        errors.append("anthropic_compat.model_aliases 必须是对象")
    out["model_aliases"] = clean
    return out


def _validate_quiet_hours(raw, errors):
    """安静时段：坏区间拒绝保存，避免「设了却没生效」的错觉。"""
    cfg = normalize_quiet(raw if raw is not None else dict(QUIET_DEFAULT))
    if cfg["invalid_ranges"]:
        errors.append("quiet_hours.ranges 含非法时段：%s（应为 HH:MM-HH:MM）"
                      % "、".join(cfg["invalid_ranges"]))
    return {"enabled": cfg["enabled"], "ranges": cfg["ranges"]}


def _validate_listen_networks(raw):
    """监听网段白名单（CIDR）。缺省回环 + Tailscale 100.64.0.0/28。"""
    default = ["127.0.0.1/32", "::1/128", "100.64.0.0/28"]
    if raw is None:
        return list(default)
    if isinstance(raw, str):
        raw = re.split(r"[,，\s]+", raw)
    if not isinstance(raw, list):
        return list(default)
    out = [str(x).strip() for x in raw if str(x).strip()]
    return out or list(default)


def _validate_admin_auth(raw, old=None):
    """管理页登录账号；密码留空沿用旧值。缺省 admin/admin。"""
    old = old if isinstance(old, dict) else {}
    r = raw if isinstance(raw, dict) else {}
    username = str(r.get("username") or old.get("username") or "admin").strip()
    if not username or len(username) > 64:
        username = "admin"
    pwd_raw = r.get("password")
    pwd = str(pwd_raw).strip() if pwd_raw is not None else ""
    if not pwd or _is_empty_or_masked(pwd):
        pwd = str(old.get("password") or "admin")
    return {"username": username, "password": pwd}


def validate_config(raw, old_cfg=None) -> tuple:
    """校验并规范化配置。返回 (config, errors, warnings)。errors 非空则拒绝保存。

    old_cfg 传入时启用内置通道保护：web / mobilework / zhanlu_kilo / zhanlu 可改名，
    不可删除或改类型。
    """
    errors, warnings = [], []
    if not isinstance(raw, dict):
        return {}, ["配置必须是 JSON 对象"], []

    out = {}

    # kind 命名版本标记：写回时必须保留，否则下次加载会把新 kind 当旧配置再迁一次
    # （新直连 kind=zhanlu 会被误迁成 zhanlu_kilo）。
    out["kind_schema"] = KIND_SCHEMA

    # host / port / require_key / keys / public_prefixes
    out["host"] = str(raw.get("host") or "127.0.0.1")
    out["port"] = _coerce_int(raw.get("port"), 8090, "port", errors, minimum=1)
    out["require_key"] = _coerce_bool(raw.get("require_key", True))
    keys = raw.get("keys")
    if keys is None:
        out["keys"] = []
    elif isinstance(keys, list):
        out["keys"] = [str(k).strip() for k in keys if str(k).strip()]
    else:
        out["keys"] = re.split(r"[,，\s]+", str(keys))
        out["keys"] = [k for k in (x.strip() for x in out["keys"]) if k]

    out["listen_networks"] = _validate_listen_networks(raw.get("listen_networks"))
    out["admin_auth"] = _validate_admin_auth(
        raw.get("admin_auth"), (old_cfg or {}).get("admin_auth"))

    pfx = raw.get("public_prefixes")
    if pfx is None:
        out["public_prefixes"] = ["/v1/", "/healthz"]
    elif isinstance(pfx, list):
        out["public_prefixes"] = [str(p).strip() for p in pfx if str(p).strip()]
    else:
        out["public_prefixes"] = ["/v1/", "/healthz"]

    # pool 段
    p = raw.get("pool") or {}
    if not isinstance(p, dict):
        errors.append("pool 必须是对象")
        p = {}
    pool = {}
    for k, default, minimum in (("fail_threshold", 3, 1), ("cooldown", 300, 5),
                                ("half_open_probes", 1, 1)):
        pool[k] = _coerce_int(p.get(k), default, "pool.%s" % k, errors, minimum=minimum)
    pool["affinity_window"] = _coerce_float(
        p.get("affinity_window"), 15.0, "pool.affinity_window", errors, minimum=0)
    pool["prefer_official"] = _coerce_bool(p.get("prefer_official", False))
    # 上游不可用（超时/5xx/连接失败）同通道重试次数：默认 1 次（至少再试一次），
    # 0 关闭；上限 5 防止单请求在上游无限打转。
    pool["same_channel_retries"] = min(5, _coerce_int(
        p.get("same_channel_retries"), 1, "pool.same_channel_retries", errors,
        minimum=0))
    out["pool"] = pool

    # channels
    chs = raw.get("channels")
    if not isinstance(chs, list):
        errors.append("channels 必须是数组")
        out["channels"] = []
    else:
        seen = set()
        items = []
        for i, ch in enumerate(chs):
            item = _validate_channel(ch, errors, warnings, old_cfg=old_cfg)
            if item is None:
                continue
            if item["id"] in seen:
                errors.append("通道 id %r 重复" % item["id"])
                continue
            seen.add(item["id"])
            items.append(item)
        # 内置通道保护：按 kind 计数，改名（id 变化）不受影响；删除或改类型会被拦下
        if old_cfg is not None:
            old_counts = {}
            for c in (old_cfg.get("channels") or []):
                k = c.get("kind")
                if k in PROTECTED_KINDS:
                    old_counts[k] = old_counts.get(k, 0) + 1
            new_counts = {}
            for c in items:
                k = c.get("kind")
                if k in PROTECTED_KINDS:
                    new_counts[k] = new_counts.get(k, 0) + 1
            for k in PROTECTED_KINDS:
                if new_counts.get(k, 0) < old_counts.get(k, 0):
                    errors.append("内置通道「%s」不可删除或更改类型（可改名：%d -> %d）"
                                  % (KIND_LABEL.get(k, k), old_counts.get(k, 0),
                                     new_counts.get(k, 0)))
        items.sort(key=lambda x: (x.get("priority", 10), x.get("id", "")))
        out["channels"] = items

    # 资源池（模型顺序 + 提供者顺序）
    channel_ids = {c["id"] for c in out.get("channels", [])}
    out["model_pool"] = _validate_model_pool(raw.get("model_pool"), channel_ids,
                                             errors, warnings)

    # 虚拟地址池：内置 auto_router + 自定义 auto_pools，对外 id 全局唯一
    real_model_ids = {m["id"] for m in out["model_pool"]}
    reserved_ids = set()
    out["auto_router"] = _validate_auto_router(
        raw.get("auto_router"), channel_ids, real_model_ids,
        reserved_ids, errors, warnings)
    out["auto_pools"] = _validate_auto_pools(
        raw.get("auto_pools"), channel_ids, real_model_ids,
        reserved_ids, errors, warnings)

    # 主动可达性监测（定时 + 手工触发 + 不可达同步停用模型）
    out["health_check"] = _validate_health_check(raw.get("health_check"), errors)

    # 模型级可用性（清单核对 + 真实调用成功率；极小探测默认关闭）
    out["model_health"] = _validate_model_health(raw.get("model_health"), errors)

    # 安静时段：主动检测整轮跳过，统计保持不变
    out["quiet_hours"] = _validate_quiet_hours(raw.get("quiet_hours"), errors)

    # 动态排序：只影响运行时顺序，不改写 model_pool 的手工底座
    out["dynamic_sort"] = normalize_dynamic_sort(raw.get("dynamic_sort"))

    # Anthropic 兼容层（Claude Code）：缺字段保留旧值，不让页面保存悄悄清掉映射。
    ac_raw = raw.get("anthropic_compat")
    if ac_raw is not None:
        ac_cfg = _validate_anthropic_compat(ac_raw, errors)
    elif old_cfg is not None and isinstance(old_cfg.get("anthropic_compat"), dict):
        ac_cfg = _validate_anthropic_compat(old_cfg.get("anthropic_compat"), errors)
    else:
        ac_cfg = _validate_anthropic_compat({}, errors)
    out["anthropic_compat"] = ac_cfg

    # reasoning_content 回传补齐：热重载即时生效。
    # 关键：字段缺失时保留旧值，不能默认 False —— 管理页任何一次保存（比如改资源池模型）
    # 若不回传该字段，默认值会把已打开的开关悄悄关掉（2026-12-04 实际发生）。
    rr = raw.get("reasoning_repair")
    if isinstance(rr, dict) and "enabled" in rr:
        out["reasoning_repair"] = {"enabled": _coerce_bool(rr.get("enabled"))}
    elif old_cfg is not None:
        old_rr = old_cfg.get("reasoning_repair")
        out["reasoning_repair"] = {
            "enabled": _coerce_bool((old_rr or {}).get("enabled", False))
        }
    else:
        out["reasoning_repair"] = {"enabled": False}

    return out, errors, warnings


# ---------------------------------------------------------------- 密钥合并


def merge_secrets(new_cfg, old_cfg) -> dict:
    """把新配置里的空/掩码敏感字段用旧配置补回（页面保存不会抹掉密钥）。"""
    new_cfg = copy.deepcopy(new_cfg)
    # 顶层 API keys 也要保护：页面掩码不能写回磁盘，否则真实 key 永久丢失
    old_keys = old_cfg.get("keys") or []
    new_keys = new_cfg.get("keys") or []
    if new_keys and all(_is_empty_or_masked(k) for k in new_keys) and old_keys:
        new_cfg["keys"] = list(old_keys)
    old_by_id = {c.get("id"): c for c in (old_cfg.get("channels") or [])}
    # 内置通道改名后按 kind 兜底：web / mobilework / zhanlu_kilo / zhanlu 的密钥不因改名而丢失
    claimed = set()
    for ch in new_cfg.get("channels", []):
        cid = ch.get("id")
        old = old_by_id.get(cid)
        if old is None and ch.get("kind") in PROTECTED_KINDS:
            for old_c in (old_cfg.get("channels") or []):
                if (old_c.get("kind") == ch.get("kind")
                        and old_c.get("id") not in claimed):
                    old = old_c
                    break
        if old is None:
            continue
        claimed.add(old.get("id"))
        if _is_empty_or_masked(ch.get("api_key")) and old.get("api_key"):
            ch["api_key"] = old["api_key"]
        acc = ch.get("account")
        if isinstance(acc, dict) and isinstance(old.get("account"), dict):
            for k in ("password", "token", "device_id", "mobile", "email"):
                if _is_empty_or_masked(acc.get(k)) and old["account"].get(k):
                    acc[k] = old["account"][k]
        # 封禁现场（muted_until/reason）：以磁盘最新值为准，页面保存不覆盖
        old_guard_muted = {}
        if isinstance(old.get("guard"), dict):
            old_guard_muted = {k: old["guard"][k] for k in ("muted_until", "muted_reason")
                               if k in old["guard"]}
        if old_guard_muted:
            if not isinstance(ch.get("guard"), dict):
                ch["guard"] = dict(old_guard_muted)
            else:
                ch["guard"].update(old_guard_muted)
        if ch.get("kind") == "mobilework" and not ch.get("models") and old.get("models"):
            ch["models"] = old["models"]
    return new_cfg


# ---------------------------------------------------------------- 脱敏


def mask_config(cfg) -> dict:
    """输出给管理页的脱敏视图（GET /admin/api/config）。"""
    safe = copy.deepcopy(cfg)
    for ch in safe.get("channels", []):
        if ch.get("api_key"):
            ch["api_key"] = _mask(ch["api_key"])
        acc = ch.get("account")
        if isinstance(acc, dict):
            for k in ("password", "token", "device_id"):
                if acc.get(k):
                    acc[k] = _mask(acc[k])
    if "keys" in safe:
        safe["keys"] = [_mask(k) for k in safe["keys"]]
    if isinstance(safe.get("admin_auth"), dict) and safe["admin_auth"].get("password"):
        safe["admin_auth"]["password"] = _mask(safe["admin_auth"]["password"])
    return safe


# ---------------------------------------------------------------- 原子写回


def save_config(cfg, path, backup=True) -> str:
    """原子写回配置。返回提示信息。失败抛异常。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    bak_path = None
    if backup and path.exists():
        bak_path = path.with_suffix(".json.bak")
        shutil.copy2(str(path), str(bak_path))
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".config-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
            f.write("\n")
        os.replace(tmp, str(path))
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass
    hint = "已保存到 %s" % path
    if bak_path:
        hint += "（上一份备份于 %s）" % bak_path.name
    return hint
