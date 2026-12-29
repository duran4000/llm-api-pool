# -*- coding: utf-8 -*-
"""Anthropic Messages API（/v1/messages）兼容层：给 Claude Code 用。

中转对外是 OpenAI 格式（/v1/chat/completions），Claude Code 只会说 Anthropic 的
Messages 协议。本模块只做「协议翻译」，不碰选路/熔断/token 统计——翻译出来的
OpenAI 请求直接交给 routes.serve_chat()，走的还是同一套通道池与虚拟模型，因此
资源池白名单、熔断、auto-router 轮换、token 账本全部沿用，管理页请求历史也能看到。

覆盖的转换：
  - 请求：system（字符串/块数组）-> system message；messages 里 text /
    image(base64 或 url) / tool_use / tool_result 转成 OpenAI messages + tools +
    tool_calls；cache_control、metadata、thinking 等 Anthropic 专有字段丢弃。
  - 响应（非流式）：OpenAI choices[0].message -> Anthropic message（text /
    tool_use 块、stop_reason 映射、usage 映射）。
  - 响应（流式）：OpenAI SSE -> Anthropic SSE 事件序列（message_start /
    content_block_* / message_delta / message_stop），工具调用增量转成
    input_json_delta。
"""
import json
import uuid

ANTHROPIC_VERSION = "2023-06-01"
DEFAULT_MAX_TOKENS = 4096


def new_message_id():
    return "msg_" + uuid.uuid4().hex[:24]


def new_tool_id():
    return "toolu_" + uuid.uuid4().hex[:24]


# ------------------------------------------------------------------ 错误


def map_error_type(status, upstream_type=""):
    try:
        code = int(status)
    except Exception:
        code = 500
    if code == 400:
        return "invalid_request_error"
    if code == 401:
        return "authentication_error"
    if code == 403:
        return "permission_error"
    if code == 404:
        return "not_found_error"
    if code == 413:
        return "request_too_large"
    if code == 429:
        return "rate_limit_error"
    if code in (503, 529):
        return "overloaded_error"
    if code >= 500:
        return "api_error"
    return upstream_type or "api_error"


def error_body(status, message, etype=None):
    return {
        "type": "error",
        "error": {
            "type": etype or map_error_type(status),
            "message": str(message or "未知错误"),
        },
    }


# ------------------------------------------------------------------ 请求：Anthropic -> OpenAI


def _text_of(content):
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        out = []
        for b in content:
            if isinstance(b, str):
                out.append(b)
            elif isinstance(b, dict) and b.get("type") == "text":
                out.append(str(b.get("text") or ""))
        return "\n".join(x for x in out if x)
    return str(content)


def _image_url(source):
    if not isinstance(source, dict):
        return ""
    st = source.get("type")
    if st == "base64":
        data = source.get("data") or ""
        if not data:
            return ""
        mt = source.get("media_type") or "image/png"
        return "data:%s;base64,%s" % (mt, data)
    if st == "url":
        return str(source.get("url") or "")
    return ""


def _tool_result_text(content):
    """tool_result 的 content 可以是字符串或块数组，统一成文本。"""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        out = []
        for b in content:
            if isinstance(b, str):
                out.append(b)
            elif isinstance(b, dict):
                if b.get("type") == "text":
                    out.append(str(b.get("text") or ""))
                elif b.get("type") == "image":
                    out.append("[图片]")
        return "\n".join(x for x in out if x)
    return str(content)


def messages_to_openai(messages):
    """Anthropic messages 数组 -> OpenAI messages 数组。"""
    out = []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = (m.get("role") or "").strip().lower()
        content = m.get("content")
        if role == "system":
            text = _text_of(content)
            if text:
                out.append({"role": "system", "content": text})
            continue
        if role == "user":
            if isinstance(content, str):
                out.append({"role": "user", "content": content})
                continue
            tool_msgs = []
            parts = []
            for b in (content or []):
                if not isinstance(b, dict):
                    continue
                t = b.get("type")
                if t == "tool_result":
                    tool_msgs.append({
                        "role": "tool",
                        "tool_call_id": str(b.get("tool_use_id") or ""),
                        "content": _tool_result_text(b.get("content")),
                    })
                elif t == "text":
                    parts.append({"type": "text",
                                  "text": str(b.get("text") or "")})
                elif t == "image":
                    url = _image_url(b.get("source") or {})
                    if url:
                        parts.append({"type": "image_url",
                                      "image_url": {"url": url}})
                elif t == "document":
                    parts.append({"type": "text", "text": "[附件已省略]"})
            # OpenAI 要求 role=tool 紧跟在 assistant 的 tool_calls 之后，
            # 所以同一条 user 消息里的 tool_result 与文本要拆成 tool + user。
            out.extend(tool_msgs)
            if parts:
                if all(p["type"] == "text" for p in parts):
                    text = "\n".join(p["text"] for p in parts if p.get("text"))
                    if text or not tool_msgs:
                        out.append({"role": "user", "content": text})
                else:
                    out.append({"role": "user", "content": parts})
            continue
        if role == "assistant":
            if isinstance(content, str):
                out.append({"role": "assistant", "content": content})
                continue
            texts = []
            tool_calls = []
            for b in (content or []):
                if not isinstance(b, dict):
                    continue
                t = b.get("type")
                if t == "text":
                    texts.append(str(b.get("text") or ""))
                elif t == "tool_use":
                    inp = b.get("input")
                    if inp is None:
                        inp = {}
                    try:
                        args = json.dumps(inp, ensure_ascii=False)
                    except Exception:
                        args = "{}"
                    tool_calls.append({
                        "id": str(b.get("id") or new_tool_id()),
                        "type": "function",
                        "function": {
                            "name": str(b.get("name") or ""),
                            "arguments": args,
                        },
                    })
                # thinking / redacted_thinking 不回传（上游不需要，也避免污染）
            item = {"role": "assistant",
                    "content": "\n".join(texts) if texts else ""}
            if tool_calls:
                item["tool_calls"] = tool_calls
            out.append(item)
            continue
        # 其它 role（如 Anthropic 没有的）忽略
    return out


def _map_tool_choice(tc):
    if tc is None:
        return None
    if isinstance(tc, str):
        return tc
    if not isinstance(tc, dict):
        return None
    t = tc.get("type")
    if t == "auto":
        return "auto"
    if t == "any":
        return "required"
    if t == "none":
        return "none"
    if t == "tool":
        name = tc.get("name")
        if name:
            return {"type": "function", "function": {"name": str(name)}}
    return None


def to_openai_request(abody, model=None):
    """Anthropic /v1/messages 请求体 -> OpenAI /v1/chat/completions 请求体。

    model 参数：兼容层解析后的模型名（别名/默认模型回退后的结果）；为空时
    取请求体里的 model。
    """
    if not isinstance(abody, dict):
        raise ValueError("请求体必须是 JSON 对象")
    name = str(model if model is not None else (abody.get("model") or "")).strip()
    if not name:
        raise ValueError("缺少 model 字段")

    msgs = []
    sys_text = _text_of(abody.get("system"))
    if sys_text:
        msgs.append({"role": "system", "content": sys_text})
    msgs.extend(messages_to_openai(abody.get("messages")))
    if not msgs:
        msgs.append({"role": "user", "content": ""})

    oa = {"model": name, "messages": msgs}
    if abody.get("max_tokens") is not None:
        try:
            oa["max_tokens"] = max(1, int(abody["max_tokens"]))
        except (TypeError, ValueError):
            pass
    if abody.get("temperature") is not None:
        oa["temperature"] = abody["temperature"]
    if abody.get("top_p") is not None:
        oa["top_p"] = abody["top_p"]
    if abody.get("stream"):
        oa["stream"] = True
    stop = abody.get("stop_sequences")
    if isinstance(stop, list) and stop:
        oa["stop"] = [str(x) for x in stop if str(x)]

    tools = abody.get("tools")
    oa_tools = []
    if isinstance(tools, list):
        for t in tools:
            if not isinstance(t, dict) or not t.get("name"):
                continue
            if t.get("type") not in (None, "custom"):
                continue  # 跳过 Anthropic 服务端工具（web_search 等）
            schema = t.get("input_schema")
            if not isinstance(schema, dict) or not schema:
                schema = {"type": "object", "properties": {}}
            oa_tools.append({
                "type": "function",
                "function": {
                    "name": str(t["name"]),
                    "description": str(t.get("description") or ""),
                    "parameters": schema,
                },
            })
    if oa_tools:
        oa["tools"] = oa_tools
        mapped = _map_tool_choice(abody.get("tool_choice"))
        if mapped is not None:
            oa["tool_choice"] = mapped
    return oa


def estimate_input_tokens(abody):
    """粗估输入 token（count_tokens 与流式 usage 兜底用）。"""
    from common import estimate_tokens
    try:
        src = {
            "system": abody.get("system"),
            "messages": abody.get("messages"),
            "tools": abody.get("tools"),
        }
        return max(1, estimate_tokens(json.dumps(src, ensure_ascii=False, default=str)))
    except Exception:
        return 0


# ------------------------------------------------------------------ 响应：OpenAI -> Anthropic


_FINISH_MAP = {
    "stop": "end_turn",
    "length": "max_tokens",
    "tool_calls": "tool_use",
    "function_call": "tool_use",
    "content_filter": "end_turn",
}


def _stop_reason(finish_reason, has_tool_use):
    sr = _FINISH_MAP.get(str(finish_reason or "").strip().lower())
    if sr:
        if sr == "end_turn" and has_tool_use:
            return "tool_use"
        return sr
    return "tool_use" if has_tool_use else "end_turn"


def _openai_content_text(content):
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        out = []
        for p in content:
            if isinstance(p, dict) and p.get("type") in ("text", "output_text"):
                out.append(str(p.get("text") or ""))
            elif isinstance(p, str):
                out.append(p)
        return "".join(out)
    return str(content)


def _parse_tool_args(raw):
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            v = json.loads(raw)
        except Exception:
            return {"_raw": raw}
        if isinstance(v, dict):
            return v
        return {"value": v}
    return {}


def openai_to_anthropic(data, model=None):
    """OpenAI 非流式响应 -> Anthropic message 对象。"""
    if not isinstance(data, dict):
        data = {}
    choices = data.get("choices") or []
    choice = choices[0] if choices and isinstance(choices[0], dict) else {}
    msg = choice.get("message") or {}
    if not isinstance(msg, dict):
        msg = {}
    blocks = []
    text = _openai_content_text(msg.get("content"))
    if text:
        blocks.append({"type": "text", "text": text})
    has_tool = False
    for tc in (msg.get("tool_calls") or []):
        if not isinstance(tc, dict):
            continue
        fn = tc.get("function") or {}
        if not isinstance(fn, dict):
            fn = {}
        blocks.append({
            "type": "tool_use",
            "id": str(tc.get("id") or new_tool_id()),
            "name": str(fn.get("name") or ""),
            "input": _parse_tool_args(fn.get("arguments")),
        })
        has_tool = True
    if not blocks:
        blocks.append({"type": "text", "text": ""})
    usage = data.get("usage") or {}
    if not isinstance(usage, dict):
        usage = {}
    return {
        "id": new_message_id(),
        "type": "message",
        "role": "assistant",
        "model": str(model or data.get("model") or ""),
        "content": blocks,
        "stop_reason": _stop_reason(choice.get("finish_reason"), has_tool),
        "stop_sequence": None,
        "usage": {
            "input_tokens": int(usage.get("prompt_tokens") or 0),
            "output_tokens": int(usage.get("completion_tokens") or 0),
        },
    }


# ------------------------------------------------------------------ 流式：OpenAI SSE -> Anthropic SSE


def _ev(event, obj):
    return ("event: %s\ndata: %s\n\n" % (
        event, json.dumps(obj, ensure_ascii=False))).encode("utf-8")


class AnthropicStreamTranslator:
    """把 OpenAI SSE 字节流逐块翻译成 Anthropic Messages SSE 事件。

    用法：start() -> feed(chunk)... -> finish()。所有方法都返回要写出的
    bytes 列表（拼接即可）；feed 支持半帧（按换行缓冲）。
    """

    def __init__(self, model, msg_id=None, fallback_input_tokens=0):
        self.model = str(model or "")
        self.msg_id = msg_id or new_message_id()
        self._next_block = 0
        self._cur = None          # 当前打开的块 {"kind", "index", "tool_key"?}
        self._tools = {}          # OpenAI tool_call index -> 状态
        self._finish_reason = None
        self._usage = {"input_tokens": int(fallback_input_tokens or 0),
                       "output_tokens": 0}
        self._usage_seen = False
        self._buf = b""
        self._text_len = 0        # 估算 completion 用
        self._done = False
        self._seen_event = False

    # ---- 基础事件

    def start(self):
        self._seen_event = True
        return [_ev("message_start", {
            "type": "message_start",
            "message": {
                "id": self.msg_id,
                "type": "message",
                "role": "assistant",
                "model": self.model,
                "content": [],
                "stop_reason": None,
                "stop_sequence": None,
                "usage": {"input_tokens": self._usage["input_tokens"],
                          "output_tokens": 0},
            },
        })]

    def ping(self):
        return _ev("ping", {"type": "ping"})

    def error(self, etype, message):
        self._done = True
        return [_ev("error", {
            "type": "error",
            "error": {"type": etype or "api_error", "message": str(message or "")},
        })]

    # ---- 块管理

    def _close_current(self, out):
        if self._cur is not None:
            out.append(_ev("content_block_stop", {
                "type": "content_block_stop", "index": self._cur["index"]}))
            self._cur = None

    def _ensure_text(self, out):
        if self._cur is not None and self._cur.get("kind") == "text":
            return
        self._close_current(out)
        idx = self._next_block
        self._next_block += 1
        out.append(_ev("content_block_start", {
            "type": "content_block_start", "index": idx,
            "content_block": {"type": "text", "text": ""}}))
        self._cur = {"kind": "text", "index": idx}

    def _open_tool(self, out, key, st):
        """给工具调用分配 content block index 并发出 content_block_start。"""
        self._close_current(out)
        idx = self._next_block
        self._next_block += 1
        st["index"] = idx
        if not st.get("id"):
            st["id"] = new_tool_id()
        out.append(_ev("content_block_start", {
            "type": "content_block_start", "index": idx,
            "content_block": {
                "type": "tool_use", "id": st["id"],
                "name": st.get("name") or "tool", "input": {},
            }}))
        self._cur = {"kind": "tool_use", "index": idx, "tool_key": key}
        # 先到的参数分片等 name 到位后再补发
        for partial in st.get("pending") or []:
            if partial:
                out.append(_ev("content_block_delta", {
                    "type": "content_block_delta", "index": idx,
                    "delta": {"type": "input_json_delta",
                              "partial_json": partial}}))
        st["pending"] = []

    def _tool_delta(self, out, tc):
        if not isinstance(tc, dict):
            return
        try:
            key = int(tc.get("index") or 0)
        except (TypeError, ValueError):
            key = 0
        fn = tc.get("function") or {}
        if not isinstance(fn, dict):
            fn = {}
        st = self._tools.get(key)
        if st is None:
            st = {"id": "", "name": "", "index": None, "pending": []}
            self._tools[key] = st
        if tc.get("id"):
            st["id"] = str(tc["id"])
        if fn.get("name"):
            st["name"] = str(fn["name"]) if not st["name"] else st["name"] + str(fn["name"])
        args = fn.get("arguments")
        if not isinstance(args, str):
            args = "" if args is None else json.dumps(args, ensure_ascii=False)
        if st["index"] is None:
            # 第一帧一般已带 id + name，可以立刻开块；没带就先攒着。
            if st["name"] and (st["id"] or args):
                st["pending"].append(args)
                self._open_tool(out, key, st)
            elif args:
                st["pending"].append(args)
            return
        if args:
            out.append(_ev("content_block_delta", {
                "type": "content_block_delta", "index": st["index"],
                "delta": {"type": "input_json_delta", "partial_json": args}}))

    # ---- 主处理

    def _handle_obj(self, obj):
        out = []
        if not isinstance(obj, dict):
            return out
        if "error" in obj and isinstance(obj["error"], dict):
            err = obj["error"]
            return self.error("api_error", err.get("message") or err)
        u = obj.get("usage")
        if isinstance(u, dict):
            if u.get("prompt_tokens") is not None:
                self._usage["input_tokens"] = int(u["prompt_tokens"] or 0)
                self._usage_seen = True
            if u.get("completion_tokens") is not None:
                self._usage["output_tokens"] = int(u["completion_tokens"] or 0)
                self._usage_seen = True
        choices = obj.get("choices") or []
        if not choices:
            return out
        choice = choices[0] if isinstance(choices[0], dict) else {}
        delta = choice.get("delta") or {}
        if isinstance(delta, dict):
            text = delta.get("content")
            if isinstance(text, str) and text:
                self._ensure_text(out)
                self._text_len += len(text)
                out.append(_ev("content_block_delta", {
                    "type": "content_block_delta", "index": self._cur["index"],
                    "delta": {"type": "text_delta", "text": text}}))
            for tc in (delta.get("tool_calls") or []):
                self._tool_delta(out, tc)
        fr = choice.get("finish_reason")
        if fr:
            self._finish_reason = fr
        return out

    def feed(self, chunk):
        """喂一段 OpenAI SSE 字节（可含多帧/半帧），返回要输出的 Anthropic 帧。"""
        out = []
        if self._done:
            return out
        if isinstance(chunk, str):
            chunk = chunk.encode("utf-8")
        self._buf += chunk or b""
        while b"\n" in self._buf:
            line, self._buf = self._buf.split(b"\n", 1)
            text = line.strip()
            if not text:
                continue
            if text.startswith(b":"):
                # OpenAI SSE 注释帧（: ping）-> Anthropic ping 事件
                out.append(self.ping())
                continue
            if not text.startswith(b"data:"):
                continue
            payload = text[5:].strip()
            if not payload:
                continue
            if payload == b"[DONE]":
                out.extend(self.finish())
                return out
            try:
                obj = json.loads(payload)
            except Exception:
                continue
            out.extend(self._handle_obj(obj))
            if self._done:
                return out
        return out

    def finish(self):
        """收尾：关闭打开的块 + message_delta + message_stop。"""
        if self._done:
            return []
        out = []
        # 工具调用从没等到 name 的，补开块（name 为空也至少让调用方看见）
        for key in sorted(self._tools):
            st = self._tools[key]
            if st.get("index") is None:
                self._open_tool(out, key, st)
        self._close_current(out)
        if not self._usage_seen and self._text_len:
            from common import estimate_tokens
            self._usage["output_tokens"] = max(1, estimate_tokens("x" * self._text_len))
        sr = _stop_reason(self._finish_reason, bool(self._tools))
        out.append(_ev("message_delta", {
            "type": "message_delta",
            "delta": {"stop_reason": sr, "stop_sequence": None},
            "usage": {"input_tokens": self._usage["input_tokens"],
                      "output_tokens": self._usage["output_tokens"]},
        }))
        out.append(_ev("message_stop", {"type": "message_stop"}))
        self._done = True
        return out

    def synth_from_message(self, msg):
        """非流式 message 对象 -> 完整事件序列（上游没走 SSE 时的兜底）。"""
        out = self.start()
        for b in (msg.get("content") or []):
            idx = self._next_block
            self._next_block += 1
            if b.get("type") == "text":
                out.append(_ev("content_block_start", {
                    "type": "content_block_start", "index": idx,
                    "content_block": {"type": "text", "text": ""}}))
                if b.get("text"):
                    out.append(_ev("content_block_delta", {
                        "type": "content_block_delta", "index": idx,
                        "delta": {"type": "text_delta", "text": b["text"]}}))
                out.append(_ev("content_block_stop", {
                    "type": "content_block_stop", "index": idx}))
            elif b.get("type") == "tool_use":
                out.append(_ev("content_block_start", {
                    "type": "content_block_start", "index": idx,
                    "content_block": {"type": "tool_use", "id": b.get("id") or new_tool_id(),
                                      "name": b.get("name") or "", "input": {}}}))
                out.append(_ev("content_block_delta", {
                    "type": "content_block_delta", "index": idx,
                    "delta": {"type": "input_json_delta",
                              "partial_json": json.dumps(b.get("input") or {},
                                                         ensure_ascii=False)}}))
                out.append(_ev("content_block_stop", {
                    "type": "content_block_stop", "index": idx}))
        usage = msg.get("usage") or {}
        out.append(_ev("message_delta", {
            "type": "message_delta",
            "delta": {"stop_reason": msg.get("stop_reason") or "end_turn",
                      "stop_sequence": None},
            "usage": {"input_tokens": int(usage.get("input_tokens") or 0),
                      "output_tokens": int(usage.get("output_tokens") or 0)},
        }))
        out.append(_ev("message_stop", {"type": "message_stop"}))
        self._done = True
        return out


# ------------------------------------------------------------------ /v1/models（Anthropic 形态）


def models_list(data):
    """OpenAI 形态模型列表 -> Anthropic 形态（Claude Code 的 /v1/models 解析）。"""
    rows = []
    for m in (data or []):
        if not isinstance(m, dict):
            continue
        mid = m.get("id")
        if not mid:
            continue
        kind = "虚拟地址池" if m.get("virtual") else (m.get("channel") or "model")
        ctx = m.get("context_length")
        desc = str(m.get("description") or "")
        if ctx:
            try:
                desc = (desc + " · " if desc else "") + "上下文 %d" % int(ctx)
            except Exception:
                pass
        rows.append({
            "type": "model",
            "id": str(mid),
            "display_name": "%s（%s）" % (mid, kind),
            "created_at": "2026-01-01T00:00:00Z",
        })
    first = rows[0]["id"] if rows else None
    last = rows[-1]["id"] if rows else None
    return {
        "data": rows,
        "has_more": False,
        "first_id": first,
        "last_id": last,
    }
