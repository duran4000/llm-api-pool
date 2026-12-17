"""
模型自动探测（管理页「检测模型」用）
====================================
只读探测，不修改任何配置。按通道类型走不同来源：

- official：GET {base_url}/models（OpenAI 标准），失败给出明确原因
- mobilework：读端口文件 -> 试探本地代理 /v1/models -> 失败回退配置里的 model_table
- web：DeepSeek 网页无模型发现接口，返回内置清单并注明来源
- zhanlu_kilo（本地 Kilo CLI 桥接）：经 zl CLI 内部鉴权，无裸 /models 接口，返回内置清单并注明来源
- zhanlu（直连）：用已保存的模型映射，无对外 /models 接口，返回配置清单并注明来源

返回统一结构：
    {"ok": bool, "cid": str, "kind": str, "models": [...], "note": str, "error": str}
"""
import json
import os
import socket
import urllib.error
import urllib.request

TIMEOUT = 8.0


def _http_json(url, headers=None, timeout=TIMEOUT):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode("utf-8", "replace")
    return json.loads(raw)


def _read_port(port_file):
    path = os.path.expandvars(os.path.expanduser(
        port_file or "~/.mobilework/model-proxy-port"))
    with open(path, "r", encoding="utf-8") as f:
        raw = f.read().strip()
    digits = ""
    for ch in raw:
        if ch.isdigit():
            digits += ch
        elif digits:
            break
    if not digits:
        raise ValueError("端口文件中未找到有效端口号 %r" % raw)
    port = int(digits)
    if not (1 <= port <= 65535):
        raise ValueError("端口号超出范围：%d" % port)
    return port


def _entry(mid, **kw):
    d = {"id": str(mid).strip(), "object": "model"}
    d.update(kw)
    return d


def probe_official(ch):
    base = (ch.get("base_url") or "https://api.deepseek.com/v1").rstrip("/")
    key = ch.get("api_key") or ""
    if not key or key.startswith("sk-REPLACE"):
        return [], "", "未配置有效的 api_key，无法读取 /models"
    try:
        data = _http_json(base + "/models", {"Authorization": "Bearer " + key})
    except Exception as e:
        return [], "", "读取 %s/models 失败：%s" % (base, e)
    rows = data.get("data") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return [], "", "/models 返回格式异常（缺少 data 数组）"
    models = []
    for m in rows:
        if not isinstance(m, dict):
            continue
        mid = m.get("id")
        if not mid:
            continue
        models.append(_entry(mid, owned_by=m.get("owned_by") or "official",
                             source="upstream",
                             context_length=m.get("context_length")
                             or m.get("max_input_tokens") or 0,
                             desc=m.get("description") or ""))
    return models, "来源：%s/models（上游实时列表）" % base, ""


def probe_mobilework(ch):
    try:
        port = _read_port(ch.get("port_file"))
    except Exception as e:
        models = _from_model_table(ch)
        return models, "来源：本地配置表（端口文件读取失败）", str(e)
    base = "http://127.0.0.1:%d" % port
    errors = []
    for path in ("/v1/models", "/models"):
        try:
            data = _http_json(base + path, timeout=3.0)
            rows = data.get("data") if isinstance(data, dict) else None
            if not isinstance(rows, list):
                raise ValueError("返回格式异常")
            models = []
            for m in rows:
                if isinstance(m, dict) and m.get("id"):
                    models.append(_entry(m["id"], owned_by="mobilework",
                                         source="upstream",
                                         context_length=m.get("context_length") or 0,
                                         desc=m.get("description") or ""))
            if models:
                return models, "来源：%s%s（本地代理实时列表）" % (base, path), ""
            raise ValueError("模型列表为空")
        except Exception as e:
            errors.append("%s: %s" % (path, e))
    # 本地代理通常只暴露 /p/<name>/chat/completions，没有 /models；
    # 回退到已保存的模型表，并给出已知的默认模型作为候选。
    models = _from_model_table(ch)
    return models, "来源：本地配置表（代理未提供 /models 接口）", "；".join(errors)


# 与 MobileWorkAdapter.from_config 的默认模型表保持一致：代理未提供 /models
# 且配置里也没写 models 时，至少给出这三个已知候选。
_MW_DEFAULTS = {
    "auto": {"upstream_path": "mw-auto", "upstream_model": "auto",
             "desc": "智能推荐（上游 deepseek-v4-flash）", "context": 196608},
    "coding": {"upstream_path": "moma-coding-auto", "upstream_model": "moma/coding-auto",
               "desc": "MOMA 编码专用", "context": 196608},
    "dsv4.1-flash": {"upstream_path": "moma-dsv4-1-flash", "upstream_model": "dsv4.1-flash",
                     "desc": "大上下文快速模型，支持读图", "context": 389120},
}


def _from_model_table(ch):
    table = dict(_MW_DEFAULTS)
    table.update(ch.get("models") or {})
    out = []
    for name, info in table.items():
        if not isinstance(info, dict):
            continue
        out.append(_entry(name, owned_by="mobilework", source="config",
                          context_length=info.get("context") or 0,
                          desc=info.get("desc") or "",
                          upstream_path=info.get("upstream_path") or "",
                          upstream_model=info.get("upstream_model") or ""))
    return out


def probe_web(ch):
    out = [
        _entry("deepseek-chat", owned_by="deepseek", source="builtin",
               context_length=65536, desc="DeepSeek 网页对话模型"),
        _entry("deepseek-reasoner", owned_by="deepseek", source="builtin",
               context_length=65536, desc="DeepSeek 网页推理模型"),
    ]
    return out, "来源：内置清单（DeepSeek 网页端无模型发现接口）", ""


def probe_zhanlu_kilo(ch):
    """Zhanlu 经 zl CLI 内部鉴权，无裸 /models 端点；返回内置清单。

    模型表与 ZhanluKiloAdapter.DEFAULT_MODELS 保持一致（通道可用 model_table 覆盖）。
    不联网、不消耗 token，清单核对不该把「未知通道类型」计成一次失败探测，
    否则会把模型可用率的分母灌水拉低（health_ok/health_total）。
    """
    try:
        from adapters.zhanlu_kilo import DEFAULT_MODELS
    except Exception:
        DEFAULT_MODELS = {
            "deepseek-v4.1-flash": "moma/deepseek-v4.1-flash",
            "deepseek-latest-flash": "moma/deepseek-latest-flash",
            "glm-5.3": "moma/glm-5.3",
            "glm-5.3-flash": "moma/glm-5.3-flash",
            "qwen3.6-35b-a3b": "moma/qwen3.6-35b-a3b",
        }
    table = dict(DEFAULT_MODELS)
    table.update(ch.get("model_table") or {})
    # 裸模型名上报，与其他供应商一样由资源池/aggregate_models 追加 @通道。
    out = [
        # 不带手写上下文：真实窗口由 zl serve /provider 的 limit.context 提供，
        # admin_routes.admin_probe_models 会用官方元数据覆盖这里。
        _entry(short, owned_by="zhanlu", source="builtin",
               context_length=0, desc="Zhanlu 本地 CLI（" + mid + "）")
        for short, mid in table.items()
    ]
    return out, "来源：Zhanlu 内置清单（zl CLI 无 /models 接口）", ""


def probe_zhanlu_direct(ch):
    """直连通道：无对外 /models 接口，读配置里的模型映射（不触网、不消耗 token）。

    清单核对不该把「未知通道类型」计成一次失败探测。窗口值由适配器内置表
    提供，管理页再以实测/官方元数据覆盖，这里不写死上下文长度。
    """
    try:
        from adapters.zhanlu import DEFAULT_MODELS
    except Exception:
        DEFAULT_MODELS = {
            "deepseek-v4.1-flash": "moma/deepseek-v4.1-flash",
            "deepseek-latest-flash": "moma/deepseek-latest-flash",
            "glm-5.3": "moma/glm-5.3",
            "glm-5.3-flash": "moma/glm-5.3-flash",
            "qwen3.6-35b-a3b": "moma/qwen3.6-35b-a3b",
        }
    table = dict(DEFAULT_MODELS)
    table.update(ch.get("models") or {})
    out = [
        _entry(short, owned_by="zhanlu", source="config",
               context_length=0, desc="Zhanlu 直连（" + mid + "）")
        for short, mid in table.items()
    ]
    return out, "来源：直连通道已保存模型表（无对外 /models 接口）", ""


_PROBES = {
    "official": probe_official,
    "mobilework": probe_mobilework,
    "web": probe_web,
    "zhanlu_kilo": probe_zhanlu_kilo,
    "zhanlu": probe_zhanlu_direct,
}


def probe_channel(ch):
    """探测单个通道的模型列表。ch 为配置中的通道字典。"""
    kind = (ch.get("kind") or "").strip().lower()
    fn = _PROBES.get(kind)
    if fn is None:
        return {"ok": False, "cid": ch.get("id"), "kind": kind, "models": [],
                "note": "", "error": "未知通道类型 %r" % kind}
    try:
        models, note, error = fn(ch)
    except Exception as e:
        models, note, error = [], "", "探测异常：%r" % e
    return {
        "ok": bool(models),
        "cid": ch.get("id"),
        "kind": kind,
        "models": models,
        "note": note,
        "error": error if not models else "",
    }
