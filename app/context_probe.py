"""
上下文窗口实测（管理页「实测上下文」用）
=====================================
不猜、不读手写表：给上游发一个极小 prompt + 超大 max_tokens，
让上游自己的 preflight / 参数校验把真实窗口写在报错里，再从报错文本里解析。
zhanlu_kilo（Kilo CLI 桥接）无裸端点，改读 zl serve /provider 的官方 limit.context；
zhanlu（直连）同样不能靠 max_tokens 报错反推窗口，改读直连网关
GET /gateway/v1/model/info 的官方 limit.context（两者 source=provider-meta）。

两条通路：
- mobilework：直接打本地代理（端口文件里读），绕开适配器自己的
  clamp_output_tokens —— 它会把 max_tokens 压到 ctx/6，导致 preflight 不触发。
- official：走适配器自己的 session（curl_cffi 指纹），stream=True，
  只读第一个响应块就断开。即便上游不拒绝，也只烧 1 个 prompt token。

解析不到窗口就算「未测出」，绝不拿配置表里的手写值冒充实测结果。
web 通道没有可调用的 API，直接跳过。
"""
import json
import re
import time
import urllib.error
import urllib.request

PROBE_MAX_TOKENS = 2_000_000
TIMEOUT = 12.0
_PROMPT = "ping"
_DETAIL_LIMIT = 300

# "estimated 38 prompt tokens ... (context 389120, max_tokens 2000000)"
# "This model's maximum context length is 1048576 tokens"
# "上下文长度为 196608"
_PATTERNS = (
    re.compile(r"context\s+(?:window\s+)?(?:is\s+|of\s+|:)?\s*(\d{4,})", re.I),
    re.compile(r"maximum\s+context\s+(?:length|window|size)\s*(?:is|of|:)?\s*(\d{4,})", re.I),
    re.compile(r"context[_\s-]?length[^\d]{0,40}?(\d{4,})", re.I),
    re.compile(r"(?:上下文|语境)(?:长度|窗口|限制)[^\d]{0,12}(\d{4,})"),
)

# 上游只肯报 max_tokens 上限时的兜底：把上限 +1 再试一次，
# 有些网关这时才会吐出完整 preflight（含 context）。
_CAP_PATTERNS = (
    re.compile(r"max[_\s-]?tokens[^\d]{0,40}?(\d{4,})", re.I),
    re.compile(r"maximum\s+(?:output|completion)\s+tokens[^\d]{0,40}?(\d{4,})", re.I),
)


def extract_context(text):
    """从上游报错文本里摘出窗口值。摘不到返回 None。"""
    if not text:
        return None
    if isinstance(text, (bytes, bytearray)):
        text = text.decode("utf-8", "replace")
    s = str(text)
    for pat in _PATTERNS:
        for m in pat.finditer(s):
            try:
                n = int(m.group(1))
            except (TypeError, ValueError):
                continue
            if 1024 <= n <= 50_000_000:
                return n
    return None


def extract_token_cap(text):
    """上游只报 max_tokens 上限时，返回该上限（供二次尝试）。"""
    if not text:
        return None
    s = text.decode("utf-8", "replace") if isinstance(text, (bytes, bytearray)) else str(text)
    for pat in _CAP_PATTERNS:
        for m in pat.finditer(s):
            try:
                n = int(m.group(1))
            except (TypeError, ValueError):
                continue
            if 1024 <= n < PROBE_MAX_TOKENS:
                return n
    return None


def _result(model, cid, context=None, method="", detail="", configured=None):
    return {
        "ok": context is not None,
        "model": model,
        "cid": cid,
        "context": context,
        "method": method,
        "detail": str(detail)[:_DETAIL_LIMIT],
        "configured": configured,
        "checked_at": time.time(),
    }


def _body(model, max_tokens, stream):
    return {
        "model": model,
        "messages": [{"role": "user", "content": _PROMPT}],
        "max_tokens": int(max_tokens),
        "stream": bool(stream),
    }


def _decode(raw):
    if isinstance(raw, (bytes, bytearray)):
        return raw[:8192].decode("utf-8", "replace")
    return str(raw)[:8192]


def _friendly(detail):
    """把上游 JSON 报错压成一句人话；解析不了就原样保留。"""
    s = str(detail or "").strip()
    try:
        obj = json.loads(s)
        err = obj.get("error", obj)
        if isinstance(err, dict):
            msg = err.get("message") or err.get("msg") or ""
            if msg:
                return str(msg)[:_DETAIL_LIMIT]
    except Exception:
        pass
    return s[:_DETAIL_LIMIT]


def _probe_mobilework(adapter, model, timeout):
    """直连本地代理；绕过适配器的输出钳制，否则 preflight 不会触发。"""
    configured = None
    try:
        resolved = adapter._resolve(model)
    except Exception as e:  # noqa: BLE001
        return _result(model, adapter.cid, detail="解析 MobileWork 模型失败：%s" % e)
    if not resolved:
        return _result(model, adapter.cid,
                       detail="模型 %r 不在 MobileWork 模型表中" % model)
    url, upstream_model, _canonical, configured = resolved
    max_tokens = PROBE_MAX_TOKENS
    for attempt in range(2):
        req = urllib.request.Request(
            url, data=json.dumps(_body(upstream_model, max_tokens, False)).encode("utf-8"),
            headers={"Content-Type": "application/json",
                     "Authorization": "Bearer %s" % getattr(adapter, "upstream_api_key", "proxy"),
                     "Accept": "application/json"},
            method="POST")
        try:
            resp = urllib.request.urlopen(req, timeout=timeout)
            try:
                body = resp.read(8192)
            finally:
                resp.close()
            ctx = extract_context(body)
            detail = _decode(body).strip()
            return _result(model, adapter.cid, context=ctx,
                           method="upstream-response" if ctx else "",
                           detail=detail or "上游 200 且未披露窗口", configured=configured)
        except urllib.error.HTTPError as e:
            raw = b""
            try:
                raw = e.read(8192)
            except Exception:
                pass
            detail = _decode(raw)
            ctx = extract_context(detail)
            if ctx:
                return _result(model, adapter.cid, context=ctx, method="preflight",
                               detail=detail, configured=configured)
            # 必须用解码后的报错取上限：JSON 里的 > 会写成 \u003e，
            # 其中的 003 会截断纯文本正则的「非数字」区间。
            friendly = _friendly(detail)
            cap = extract_token_cap(friendly) if attempt == 0 else None
            if cap:
                # 部分网关先拒 max_tokens 超限，降到上限本身再试一次。
                max_tokens = cap
                continue
            hint = "（上游只报输出上限，未披露 context；不能当作实测窗口）" \
                if extract_token_cap(friendly) else ""
            return _result(model, adapter.cid,
                           detail="HTTP %s：%s%s" % (e.code, friendly or "无报错正文", hint),
                           configured=configured)
        except Exception as e:  # noqa: BLE001
            return _result(model, adapter.cid,
                           detail="请求本地代理失败：%s" % e, configured=configured)
    return _result(model, adapter.cid, detail="未能触发上游披露窗口", configured=configured)


def _probe_official(adapter, model, timeout):
    """OpenAI 兼容端点：stream 请求，拿到第一块就断开，避免长输出烧 token。"""
    if not getattr(adapter, "api_key", ""):
        return _result(model, adapter.cid, detail="通道未配置 api_key")
    session = adapter._session() if hasattr(adapter, "_session") else None
    if session is None:
        return _result(model, adapter.cid, detail="通道不支持流式探测")
    headers = dict(adapter._headers())
    headers["Accept"] = "text/event-stream"
    max_tokens = PROBE_MAX_TOKENS
    for attempt in range(2):
        try:
            resp = session.post(adapter.chat_url, headers=headers,
                                json=_body(model, max_tokens, True),
                                timeout=timeout, stream=True)
        except Exception as e:  # noqa: BLE001
            return _result(model, adapter.cid, detail="请求上游失败：%s" % str(e)[:160])
        try:
            if resp.status_code != 200:
                raw = b""
                try:
                    for chunk in resp.iter_content(chunk_size=4096):
                        raw += chunk
                        if len(raw) >= 8192:
                            break
                except Exception:
                    pass
                detail = _decode(raw)
                ctx = extract_context(detail)
                if ctx:
                    return _result(model, adapter.cid, context=ctx,
                                   method="upstream-error", detail=detail)
                friendly = _friendly(detail)
                cap = extract_token_cap(friendly) if attempt == 0 else None
                if cap:
                    max_tokens = cap
                    continue
                hint = "（上游只报输出上限，未披露 context；不能当作实测窗口）" \
                    if extract_token_cap(friendly) else ""
                return _result(model, adapter.cid,
                               detail="HTTP %s：%s%s" % (resp.status_code,
                                                        friendly or "无报错正文", hint))
            # 200：读一块就断开；SSE 错误帧也可能藏在这里。
            try:
                first = next(resp.iter_content(chunk_size=1024), b"")
            except Exception:
                first = b""
            ctx = extract_context(first)
            return _result(model, adapter.cid, context=ctx,
                           method="stream-first-chunk" if ctx else "",
                           detail=_decode(first).strip() if ctx else
                           "上游接受请求但未在首块中披露窗口（已立即断开，未产生完整回复）")
        finally:
            try:
                resp.close()
            except Exception:
                pass
    return _result(model, adapter.cid, detail="未能触发上游披露窗口")


def measure_context(adapter, model, timeout=TIMEOUT):
    """实测单个 (模型, 供应商) 的上下文窗口。不写配置、不进统计。"""
    model = str(model or "").strip()
    cid = getattr(adapter, "cid", "")
    kind = getattr(adapter, "kind", "")
    if kind == "web":
        return _result(model, cid, detail="网页桥接没有可调用的 API，跳过实测")
    if kind == "mobilework":
        return _probe_mobilework(adapter, model, timeout)
    if kind == "official":
        return _probe_official(adapter, model, timeout)
    if kind == "zhanlu_kilo":
        # Zhanlu Kilo CLI 的鉴权与上游网关都在 zl CLI 内部，没有可供 preflight 探测的裸端点；
        # 但 zl serve GET /provider 会给出权威的 limit.context，比手写 196608 可靠，
        # 也比「超大 max_tokens 骗上游报错」更贴近平实语义。标注 source=provider-meta，
        # 不冒充 preflight 实测。
        getter = getattr(adapter, "meta_for", None)
        info = getter(model) if getter is not None else None
        if info and info.get("context"):
            return _result(
                model, cid, context=info["context"], method="provider-meta",
                detail="zl serve /provider 官方模型元数据：limit.context=%d，limit.output=%s"
                       % (info["context"], info.get("output")))
        return _result(model, cid,
                       detail="未能读取 zl /provider 官方模型元数据，未测出上下文窗口")
    if kind == "zhanlu":
        # 直连网关的 /v1/chat/completions 对超大 max_tokens 只回泛化 400，
        # 不披露 context；官方窗口在 GET /gateway/v1/model/info 的
        # model_info.limit.context 里（zl.exe 客户端也读它）。同样标
        # source=provider-meta，不冒充 preflight 实测。
        getter = getattr(adapter, "meta_for", None)
        info = getter(model) if getter is not None else None
        if info and info.get("context"):
            return _result(
                model, cid, context=info["context"], method="provider-meta",
                detail="直连 /gateway/v1/model/info 官方模型元数据：limit.context=%d，limit.output=%s"
                       % (info["context"], info.get("output")))
        return _result(model, cid,
                       detail="未能读取直连 /gateway/v1/model/info 官方模型元数据，未测出上下文窗口")
    return _result(model, cid, detail="通道类型 %r 暂不支持上下文实测" % kind)
