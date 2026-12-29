# -*- coding: utf-8 -*-
"""Anthropic Messages API 兼容层（Claude Code）回归测试。

纯内存假适配器 + FastAPI TestClient，不触网：
  A1 请求映射：system / text / image / tool_use / tool_result / tools / tool_choice
  A2 非流式响应：text / tool_use 块、stop_reason、usage 映射
  A3 流式 SSE 翻译：message_start → content_block_* → message_delta → message_stop
  A4 /v1/messages 端到端：走通道池（资源池/虚拟模型/会话亲和/统计），x-api-key 鉴权
  A5 错误映射：400 → invalid_request_error（Anthropic 形态）
  A6 模型解析：别名 / 默认模型 / 原样透传
  A7 count_tokens：本地估算、不调上游
  A8 配置校验 anthropic_compat 保留字段
全部本地翻译，不依赖真实上游。
"""
import json
import os
import sys
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app", "adapters"))

# routes._check_auth 按需 import app；用空 keys 的假模块跳过鉴权
_fake_app = types.ModuleType("app")
_fake_app.API_KEYS = set()
_fake_app.REQUIRE_KEY = False
sys.modules.setdefault("app", _fake_app)

from base import Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED  # noqa: E402
from common import RecentBuffer  # noqa: E402
from config_editor import validate_config  # noqa: E402
from pool import ChannelPool  # noqa: E402
import routes as R  # noqa: E402
from routes import router  # noqa: E402
import anthropic_compat as ac  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS  %s" % name)
    else:
        FAIL += 1
        print("  FAIL  %s  %s" % (name, detail))


AUTO_CFG = {"enabled": True, "id": "auto-router", "strategy": "priority",
            "rotation_scope": "client", "candidates": []}


class MemAdapter(Adapter):
    """假通道：默认返回带文本 + tool_call 的 OpenAI 响应，可脚本化。"""

    def __init__(self, cid, priority, models=None, script=None, stream_sse=None):
        super().__init__(cid, "mem-" + cid, priority)
        self.models = models or ["m1"]
        self.script = list(script or [])
        self.calls = 0
        self.last_body = None
        self.bodies = []
        self.stream_sse = stream_sse

    def supports_model(self, model):
        return model in self.models

    def list_models(self):
        return [{"id": m, "owned_by": self.cid} for m in self.models]

    def health(self):
        return {"ok": True, "detail": ""}

    def chat(self, body, stream):
        self.calls += 1
        self.last_body = dict(body)
        self.bodies.append(dict(body))
        step = self.script.pop(0) if self.script else "ok"
        if isinstance(step, Exception):
            raise step
        if stream:
            sse = self.stream_sse or (
                b'data: {"choices":[{"delta":{"role":"assistant","content":""}}]}\n\n'
                b'data: {"choices":[{"delta":{"content":"\xe4\xbd\xa0\xe5\xa5\xbd"}}]}\n\n'
                b'data: {"choices":[{"delta":{"content":"\xe4\xb8\x96\xe7\x95\x8c"}}]}\n\n'
                b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                b'data: {"usage":{"prompt_tokens":11,"completion_tokens":2},"choices":[]}\n\n'
                b'data: [DONE]\n\n')

            def gen():
                yield sse
            return gen(), body.get("model"), {"prompt_tokens": 0, "completion_tokens": 0}
        return ({"id": "chatcmpl-x", "object": "chat.completion",
                 "choices": [{"index": 0, "message": {
                     "role": "assistant", "content": "你好世界"}, "finish_reason": "stop"}],
                 "usage": {"prompt_tokens": 11, "completion_tokens": 2},
                 "model": body.get("model")},
                body.get("model"),
                {"prompt_tokens": 11, "completion_tokens": 2})


def mk_app(pool, config=None):
    app = FastAPI()
    app.include_router(router)
    app.state.pool = pool
    app.state.recent_buffer = RecentBuffer()
    app.state.config = config or {}
    return app


def mk_pool(adapters, models=None, auto_router=None):
    return ChannelPool(
        adapters,
        model_pool=models if models is not None else [
            {"id": "m1", "providers": ["a"], "enabled": True},
        ],
        auto_router_config=auto_router or AUTO_CFG,
    )


# ------------------------------------------------------------------ A1 请求映射


def t_request_map():
    print("== A1 请求映射 Anthropic -> OpenAI ==")
    oa = ac.to_openai_request({
        "model": "claude-sonnet-4-5",
        "max_tokens": 1024,
        "system": "你是助手",
        "temperature": 0.2,
        "stop_sequences": ["END"],
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "看图"},
                                         {"type": "image",
                                          "source": {"type": "base64", "media_type": "image/png",
                                                     "data": "AAAA"}}]},
            {"role": "assistant", "content": [
                {"type": "text", "text": "我看看"},
                {"type": "thinking", "thinking": "内部思考", "signature": "sig"},
                {"type": "tool_use", "id": "toolu_1", "name": "get_weather",
                 "input": {"city": "北京"}}]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_1",
                 "content": [{"type": "text", "text": "晴"}]},
                {"type": "text", "text": "然后呢"}]},
        ],
        "tools": [{"name": "get_weather", "description": "查天气",
                   "input_schema": {"type": "object",
                                    "properties": {"city": {"type": "string"}}}}],
        "tool_choice": {"type": "any"},
        "metadata": {"user_id": "u1"},
    })
    check("model 保留", oa["model"] == "claude-sonnet-4-5", oa.get("model"))
    check("max_tokens 保留", oa["max_tokens"] == 1024, oa.get("max_tokens"))
    check("system 转 system message",
          oa["messages"][0] == {"role": "system", "content": "你是助手"}, oa["messages"][:2])
    m_user = oa["messages"][1]
    check("user 多模态转 image_url",
          isinstance(m_user["content"], list) and
          m_user["content"][0] == {"type": "text", "text": "看图"} and
          m_user["content"][1]["type"] == "image_url" and
          m_user["content"][1]["image_url"]["url"].startswith("data:image/png;base64,"),
          m_user)
    asst = oa["messages"][2]
    check("assistant text 保留", asst["role"] == "assistant" and asst["content"] == "我看看", asst)
    check("thinking 丢弃", "thinking" not in json.dumps(asst, ensure_ascii=False), asst)
    tc = (asst.get("tool_calls") or [{}])[0]
    check("tool_use 转 tool_calls",
          tc.get("id") == "toolu_1" and tc["function"]["name"] == "get_weather" and
          json.loads(tc["function"]["arguments"]) == {"city": "北京"}, tc)
    tool_msg = oa["messages"][3]
    check("tool_result 转 role=tool",
          tool_msg["role"] == "tool" and tool_msg["tool_call_id"] == "toolu_1"
          and tool_msg["content"] == "晴", tool_msg)
    tail = oa["messages"][4]
    check("同条 user 的文本拆成 user 消息", tail["role"] == "user" and tail["content"] == "然后呢",
          tail)
    check("tools 转 OpenAI function",
          oa["tools"][0]["type"] == "function" and
          oa["tools"][0]["function"]["name"] == "get_weather" and
          oa["tools"][0]["function"]["parameters"]["properties"]["city"]["type"] == "string",
          oa.get("tools"))
    check("tool_choice any -> required", oa.get("tool_choice") == "required", oa.get("tool_choice"))
    check("stop_sequences 转 stop", oa.get("stop") == ["END"], oa.get("stop"))
    check("model 覆盖参数生效",
          ac.to_openai_request({"model": "x", "messages": [{"role": "user", "content": "hi"}]},
                               model="auto-router")["model"] == "auto-router")

    # 字符串 content 与空消息兜底
    oa2 = ac.to_openai_request({"model": "m", "messages": [
        {"role": "user", "content": "纯文本"}]})
    check("字符串 content 直通", oa2["messages"] == [{"role": "user", "content": "纯文本"}],
          oa2["messages"])
    oa3 = ac.to_openai_request({"model": "m", "messages": []})
    check("空 messages 补 user", oa3["messages"] == [{"role": "user", "content": ""}], oa3)


# ------------------------------------------------------------------ A2 非流式响应


def t_response_map():
    print("== A2 响应映射 OpenAI -> Anthropic ==")
    msg = ac.openai_to_anthropic({
        "choices": [{"message": {"role": "assistant", "content": "你好",
                                 "reasoning_content": "想想"}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 12, "completion_tokens": 3},
    }, model="m1")
    check("type=message", msg["type"] == "message" and msg["role"] == "assistant", msg)
    check("text 块", msg["content"] == [{"type": "text", "text": "你好"}], msg["content"])
    check("finish stop -> end_turn", msg["stop_reason"] == "end_turn", msg.get("stop_reason"))
    check("usage 映射",
          msg["usage"] == {"input_tokens": 12, "output_tokens": 3}, msg["usage"])

    msg2 = ac.openai_to_anthropic({
        "choices": [{"message": {"role": "assistant", "content": None,
                                 "tool_calls": [{"id": "call_x", "type": "function",
                                                 "function": {"name": "f",
                                                              "arguments": "{\"a\":1}"}}]},
                     "finish_reason": "tool_calls"}],
        "usage": {"prompt_tokens": 5, "completion_tokens": 4},
    }, model="m1")
    blocks = msg2["content"]
    check("tool_use 块", blocks[0]["type"] == "tool_use" and blocks[0]["id"] == "call_x"
          and blocks[0]["name"] == "f" and blocks[0]["input"] == {"a": 1}, blocks)
    check("finish tool_calls -> tool_use", msg2["stop_reason"] == "tool_use", msg2["stop_reason"])
    msg3 = ac.openai_to_anthropic({"choices": [{"message": {"content": "截断"},
                                                "finish_reason": "length"}],
                                   "usage": {}}, model="m1")
    check("finish length -> max_tokens", msg3["stop_reason"] == "max_tokens", msg3["stop_reason"])
    msg4 = ac.openai_to_anthropic({"choices": [{"message": {"content": "x"},
                                                "finish_reason": "stop"}]}, model="m1")
    check("无 usage 时为 0", msg4["usage"] == {"input_tokens": 0, "output_tokens": 0}, msg4["usage"])


# ------------------------------------------------------------------ A3 SSE 翻译


def _parse_sse(text):
    events = []
    ev = None
    for line in text.splitlines():
        if line.startswith("event: "):
            ev = line[7:].strip()
        elif line.startswith("data: "):
            data = line[6:].strip()
            if data:
                events.append((ev, json.loads(data)))
    return events


def t_stream_translate():
    print("== A3 流式 SSE 翻译 ==")
    tr = ac.AnthropicStreamTranslator("m1", fallback_input_tokens=9)
    raw = (
        b'data: {"choices":[{"delta":{"role":"assistant","content":""}}]}\n\n'
        b'data: {"choices":[{"delta":{"content":"\xe4\xbd\xa0"}}]}\n\n'
        b'data: {"choices":[{"delta":{"content":"\xe5\xa5\xbd"}}]}\n\n'
        b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
        b'data: {"usage":{"prompt_tokens":11,"completion_tokens":2},"choices":[]}\n\n'
        b'data: [DONE]\n\n'
    )
    out = b"".join(tr.start() + tr.feed(raw))
    events = _parse_sse(out.decode("utf-8"))
    kinds = [e[0] for e in events]
    check("首事件 message_start", kinds[0] == "message_start", kinds)
    check("有 content_block_start", "content_block_start" in kinds, kinds)
    check("有 content_block_delta", "content_block_delta" in kinds, kinds)
    check("有 content_block_stop", "content_block_stop" in kinds, kinds)
    check("有 message_delta", "message_delta" in kinds, kinds)
    check("末事件 message_stop", kinds[-1] == "message_stop", kinds)
    text = "".join(e[1]["delta"]["text"] for e in events
                   if e[0] == "content_block_delta" and e[1]["delta"].get("type") == "text_delta")
    check("文本拼接正确", text == "你好", text)
    start = [e[1] for e in events if e[0] == "message_start"][0]
    check("message_start 带兜底 input_tokens",
          start["message"]["usage"]["input_tokens"] == 9, start)
    delta = [e[1] for e in events if e[0] == "message_delta"][0]
    check("message_delta stop_reason=end_turn", delta["delta"]["stop_reason"] == "end_turn", delta)
    check("message_delta usage 用上游值",
          delta["usage"] == {"input_tokens": 11, "output_tokens": 2}, delta)

    # 半帧：逐字节喂也能拼出完整事件
    tr2 = ac.AnthropicStreamTranslator("m1")
    chunks = []
    chunks.extend(tr2.start())
    for i in range(0, len(raw), 7):
        chunks.extend(tr2.feed(raw[i:i + 7]))
    events2 = _parse_sse(b"".join(chunks).decode("utf-8"))
    text2 = "".join(e[1]["delta"]["text"] for e in events2
                    if e[0] == "content_block_delta" and e[1]["delta"].get("type") == "text_delta")
    check("逐字节分片仍正确", text2 == "你好", text2)

    # 工具调用流式：input_json_delta 累加
    def _sse(*objs):
        return b"".join(("data: %s\n\n" % json.dumps(o, ensure_ascii=False)).encode("utf-8")
                        for o in objs) + b"data: [DONE]\n\n"

    tool_sse = _sse(
        {"choices": [{"delta": {"role": "assistant", "content": None,
                                 "tool_calls": [{"index": 0, "id": "call_1",
                                                 "type": "function",
                                                 "function": {"name": "get_weather",
                                                              "arguments": ""}}]}}]},
        {"choices": [{"delta": {"tool_calls": [{"index": 0,
                                                 "function": {
                                                     "arguments": json.dumps(
                                                         {"city": "北京"},
                                                         ensure_ascii=False)}}]}}]},
        {"choices": [{"delta": {}, "finish_reason": "tool_calls"}]},
    )
    tr3 = ac.AnthropicStreamTranslator("m1")
    out3 = b"".join(tr3.start() + tr3.feed(tool_sse))
    ev3 = _parse_sse(out3.decode("utf-8"))
    start_blocks = [e[1]["content_block"] for e in ev3 if e[0] == "content_block_start"]
    check("工具块 content_block_start",
          start_blocks and start_blocks[0]["type"] == "tool_use"
          and start_blocks[0]["name"] == "get_weather" and start_blocks[0]["id"] == "call_1",
          start_blocks)
    partial = "".join(e[1]["delta"]["partial_json"] for e in ev3
                      if e[0] == "content_block_delta"
                      and e[1]["delta"].get("type") == "input_json_delta")
    check("工具参数按 partial_json 拼出 JSON",
          json.loads(partial) == {"city": "北京"}, partial)
    d3 = [e[1] for e in ev3 if e[0] == "message_delta"][0]
    check("工具调用 stop_reason=tool_use", d3["delta"]["stop_reason"] == "tool_use", d3)

    # 首帧只有 name 没 id 的情况
    tr4 = ac.AnthropicStreamTranslator("m1")
    odd = (
        b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,'
        b'"function":{"name":"f","arguments":"{}"}}]}}]}\n\n'
        b'data: [DONE]\n\n'
    )
    ev4 = _parse_sse(b"".join(tr4.start() + tr4.feed(odd)).decode("utf-8"))
    sb4 = [e[1]["content_block"] for e in ev4 if e[0] == "content_block_start"]
    check("无 id 的工具调用也能开块", sb4 and sb4[0]["type"] == "tool_use"
          and sb4[0]["name"] == "f", sb4)

    # SSE 注释帧（: ping）转 ping 事件
    tr5 = ac.AnthropicStreamTranslator("m1")
    ev5 = _parse_sse(b"".join(tr5.start() + tr5.feed(b": ping\n\n")).decode("utf-8"))
    check(": ping 转 Anthropic ping", any(e[0] == "ping" for e in ev5),
          [e[0] for e in ev5])

    # 上游 error 对象 -> error 事件
    tr6 = ac.AnthropicStreamTranslator("m1")
    ev6 = _parse_sse(b"".join(tr6.feed(b'data: {"error":{"message":"boom","type":"x"}}\n\n')
                              ).decode("utf-8"))
    check("OpenAI error 帧转 Anthropic error 事件",
          ev6 and ev6[0][0] == "error" and ev6[0][1]["type"] == "error", ev6)


# ------------------------------------------------------------------ A4 端到端


def t_http_nonstream():
    print("== A4 非流式 /v1/messages 端到端 ==")
    a = MemAdapter("a", 1, ["m1"])
    pool = mk_pool([a])
    app = mk_app(pool)
    c = TestClient(app)
    r = c.post("/v1/messages", json={
        "model": "m1", "max_tokens": 64,
        "messages": [{"role": "user", "content": "hi"}]})
    check("HTTP 200", r.status_code == 200, (r.status_code, r.text[:200]))
    body = r.json()
    check("Anthropic message 形态", body.get("type") == "message"
          and body.get("role") == "assistant", body)
    check("文本块", body["content"] == [{"type": "text", "text": "你好世界"}], body["content"])
    check("stop_reason=end_turn", body["stop_reason"] == "end_turn", body.get("stop_reason"))
    check("usage 映射", body["usage"] == {"input_tokens": 11, "output_tokens": 2}, body.get("usage"))
    check("上游拿到 OpenAI messages",
          a.last_body["messages"] == [{"role": "user", "content": "hi"}], a.last_body)
    check("上游 model 是解析后的", a.last_body["model"] == "m1", a.last_body.get("model"))
    check("回传 X-Bridge 头",
          r.headers.get("x-bridge-source") == "a", dict(r.headers))
    check("最近请求记录了真实调用", app.state.recent_buffer.snapshot(1)[0].get("ok") is True,
          app.state.recent_buffer.snapshot(1))

    # 别名：Claude Code 的 claude-sonnet-4-5 -> 资源池模型 m1
    app2 = mk_app(pool, config={"anthropic_compat": {
        "default_model": "m1", "model_aliases": {"claude-sonnet-4-5": "m1"}}})
    c2 = TestClient(app2)
    r2 = c2.post("/v1/messages", json={
        "model": "claude-sonnet-4-5", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("别名映射成功", r2.status_code == 200 and a.last_body["model"] == "m1",
          (r2.status_code, a.last_body))
    check("响应 model 回显请求原名", r2.json().get("model") == "claude-sonnet-4-5",
          r2.json().get("model"))
    check("解析后的真实模型在响应头",
          r2.headers.get("x-bridge-source") == "a", dict(r2.headers))
    # 未知模型名 + 默认模型 -> 落到 default_model
    r3 = c2.post("/v1/messages", json={
        "model": "claude-opus-4-5", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("未知模型名回退默认模型",
          r3.status_code == 200 and a.last_body["model"] == "m1", (r3.status_code, a.last_body))

    # 工具调用端到端
    class ToolAdapter(MemAdapter):
        def chat(self, body, stream):
            self.last_body = dict(body)
            return ({"choices": [{"message": {
                        "role": "assistant", "content": "",
                        "tool_calls": [{"id": "call_z", "type": "function",
                                        "function": {"name": "get_weather",
                                                     "arguments": "{\"city\":\"上海\"}"}}]},
                        "finish_reason": "tool_calls"}],
                     "usage": {"prompt_tokens": 20, "completion_tokens": 5}},
                    body.get("model"), {"prompt_tokens": 20, "completion_tokens": 5})

    at = ToolAdapter("a", 1, ["m1"])
    pool_t = mk_pool([at])
    app_t = mk_app(pool_t)
    rt = TestClient(app_t).post("/v1/messages", json={
        "model": "m1", "max_tokens": 128,
        "tools": [{"name": "get_weather", "description": "天气",
                   "input_schema": {"type": "object", "properties": {}}}],
        "messages": [{"role": "user", "content": "上海天气"}]})
    bt = rt.json()
    check("端到端工具调用 200", rt.status_code == 200, rt.text[:200])
    check("端到端返回 tool_use 块",
          bt["content"][0]["type"] == "tool_use" and bt["content"][0]["name"] == "get_weather"
          and bt["content"][0]["input"] == {"city": "上海"}, bt.get("content"))
    check("端到端 stop_reason=tool_use", bt["stop_reason"] == "tool_use", bt.get("stop_reason"))
    check("上游收到 OpenAI tools",
          at.last_body.get("tools", [{}])[0]["function"]["name"] == "get_weather",
          at.last_body.get("tools"))


def t_http_stream():
    print("== A4b 流式 /v1/messages ==")
    a = MemAdapter("a", 1, ["m1"])
    pool = mk_pool([a])
    app = mk_app(pool)
    with TestClient(app).stream("POST", "/v1/messages", json={
        "model": "m1", "max_tokens": 64, "stream": True,
        "messages": [{"role": "user", "content": "hi"}]}) as sr:
        check("流式 HTTP 200", sr.status_code == 200, sr.status_code)
        check("Content-Type 是 SSE", "text/event-stream" in sr.headers.get("content-type", ""),
              sr.headers.get("content-type"))
        raw = sr.read()
    events = _parse_sse(raw.decode("utf-8"))
    kinds = [e[0] for e in events]
    check("有 message_start", "message_start" in kinds, kinds)
    check("有 message_stop", kinds and kinds[-1] == "message_stop", kinds)
    text = "".join(e[1]["delta"]["text"] for e in events
                   if e[0] == "content_block_delta" and e[1]["delta"].get("type") == "text_delta")
    check("流式文本完整", text == "你好世界", text)
    check("流式 usage 落到最近请求",
          app.state.recent_buffer.snapshot(1)[0].get("prompt_tokens") == 11,
          app.state.recent_buffer.snapshot(1))
    check("流式" , a.calls == 1, a.calls)

    # 自定义上游 SSE：包含 : ping 注释与跨 chunk 半帧
    sse_ping = (b'data: {"choices":[{"delta":{"content":"A"}}]}\n\n'
                b': ping\n\n'
                b'data: {"choices":[{"delta":{"content":"B"}}]}\n\n'
                b'data: [DONE]\n\n')

    class PingAdapter(MemAdapter):
        def chat(self, body, stream):
            def gen():
                for i in range(0, len(sse_ping), 5):
                    yield sse_ping[i:i + 5]
            return gen(), body.get("model"), {}

    ap = PingAdapter("a", 1, ["m1"])
    pool_p = mk_pool([ap])
    app_p = mk_app(pool_p)
    with TestClient(app_p).stream("POST", "/v1/messages", json={
        "model": "m1", "max_tokens": 8, "stream": True,
        "messages": [{"role": "user", "content": "hi"}]}) as sr2:
        evp = _parse_sse(sr2.read().decode("utf-8"))
    check("半帧+ping 仍完整", any(e[0] == "ping" for e in evp) and
          "".join(e[1]["delta"]["text"] for e in evp
                  if e[0] == "content_block_delta"
                  and e[1]["delta"].get("type") == "text_delta") == "AB",
          [e[0] for e in evp])


def t_auth_and_errors():
    print("== A5 鉴权与错误映射 ==")
    a = MemAdapter("a", 1, ["m1"])
    pool = mk_pool([a])
    app = mk_app(pool)
    c = TestClient(app)
    # 默认假 app：REQUIRE_KEY=False，不鉴权
    r = c.post("/v1/messages", json={"model": "m1", "max_tokens": 8,
                                     "messages": [{"role": "user", "content": "hi"}]})
    check("免鉴权可调", r.status_code == 200, r.status_code)

    # 打开鉴权：x-api-key 走通、错误 key 401
    _fake_app.API_KEYS = {"sk-test"}
    _fake_app.REQUIRE_KEY = True
    try:
        r_ok = c.post("/v1/messages",
                      headers={"x-api-key": "sk-test"},
                      json={"model": "m1", "max_tokens": 8,
                            "messages": [{"role": "user", "content": "hi"}]})
        check("x-api-key 鉴权通过", r_ok.status_code == 200, r_ok.status_code)
        r_bearer = c.post("/v1/messages",
                          headers={"Authorization": "Bearer sk-test"},
                          json={"model": "m1", "max_tokens": 8,
                                "messages": [{"role": "user", "content": "hi"}]})
        check("Bearer 鉴权也通过", r_bearer.status_code == 200, r_bearer.status_code)
        r_bad = c.post("/v1/messages", headers={"x-api-key": "sk-wrong"},
                       json={"model": "m1", "messages": []})
        check("错误 key 401", r_bad.status_code == 401, r_bad.status_code)
        eb = r_bad.json()
        check("401 是 Anthropic error 形态",
              eb.get("type") == "error" and eb.get("error", {}).get("type") == "authentication_error",
              eb)
        # OpenAI 入口仍按 Bearer 走
        r_oa_bad = c.post("/v1/chat/completions", headers={"x-api-key": "sk-wrong"},
                          json={"model": "m1", "messages": []})
        check("OpenAI 入口错误 key 401", r_oa_bad.status_code == 401, r_oa_bad.status_code)
    finally:
        _fake_app.API_KEYS = set()
        _fake_app.REQUIRE_KEY = False

    # 上游 4xx（UPSTREAM_REJECTED）→ Anthropic 400 invalid_request_error
    a_rej = MemAdapter("a", 1, ["m1"], script=[
        UpstreamError(UPSTREAM_REJECTED, "bad param", status=400)])
    app_r = mk_app(mk_pool([a_rej]))
    rr = TestClient(app_r).post("/v1/messages", json={
        "model": "m1", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("上游 400 -> Anthropic 400", rr.status_code == 400, rr.status_code)
    er = rr.json()
    check("错误体 type=error / invalid_request_error",
          er.get("type") == "error" and er.get("error", {}).get("type") == "invalid_request_error",
          er)
    check("错误信息带原因", "bad param" in json.dumps(er, ensure_ascii=False), er)

    # 上游全挂 5xx -> 502 映射成 api_error/overloaded 之类的 Anthropic 错误
    a_down = MemAdapter("a", 1, ["m1"], script=[
        UpstreamError(UPSTREAM_UNAVAILABLE, "down1"),
        UpstreamError(UPSTREAM_UNAVAILABLE, "down2")])
    app_d = mk_app(mk_pool([a_down]))
    rd = TestClient(app_d).post("/v1/messages", json={
        "model": "m1", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("上游全挂返回 Anthropic error 体",
          rd.status_code >= 400 and rd.json().get("type") == "error", rd.text[:200])
    check("错误体含 error.type", bool(rd.json().get("error", {}).get("type")), rd.json())

    # 未开虚拟池时：未登记模型名回退到资源池里唯一的模型（Claude Code 开箱可用）
    a2 = MemAdapter("a", 1, ["m1"])
    p_noauto = ChannelPool([a2], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True}])
    app_u = mk_app(p_noauto)
    ru = TestClient(app_u).post("/v1/messages", json={
        "model": "no-such", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("未登记模型名回退资源池唯一模型",
          ru.status_code == 200 and a2.last_body["model"] == "m1", ru.text[:200])
    # default_model 被显式配成一个不存在的模型 -> 走主链路 400，且是 Anthropic 错误体
    app_bad = mk_app(p_noauto, config={"anthropic_compat": {"default_model": "ghost"}})
    rb = TestClient(app_bad).post("/v1/messages", json={
        "model": "claude-sonnet-4-5", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("默认模型指向不存在的模型 -> Anthropic 400",
          rb.status_code == 400 and rb.json().get("type") == "error", rb.text[:200])
    check("错误类型是 invalid_request_error",
          rb.json().get("error", {}).get("type") == "invalid_request_error", rb.json())
    # 开了 auto-router（默认配置）时，未知 Claude 模型名自动落到 auto-router
    a3 = MemAdapter("a", 1, ["m1"])
    app_fb = mk_app(mk_pool([a3]))
    rf = TestClient(app_fb).post("/v1/messages", json={
        "model": "claude-sonnet-4-5", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("未配置映射时未知模型名回退 auto-router",
          rf.status_code == 200 and rf.headers.get("x-bridge-resolved-model") == "m1@a",
          (rf.status_code, dict(rf.headers)))


def t_count_tokens():
    print("== A6 count_tokens ==")
    a = MemAdapter("a", 1, ["m1"])
    app = mk_app(mk_pool([a]))
    c = TestClient(app)
    r = c.post("/v1/messages/count_tokens", json={
        "model": "m1", "system": "你是助手",
        "messages": [{"role": "user", "content": "hello 世界"}]})
    check("count_tokens 200", r.status_code == 200, r.status_code)
    n = r.json().get("input_tokens")
    check("count_tokens 返回正整数", isinstance(n, int) and n > 0, r.json())
    check("count_tokens 不调上游", a.calls == 0, a.calls)


def t_virtual_and_pool():
    print("== A7 虚拟 auto-router / 统计口径 ==")
    a = MemAdapter("a", 1, ["m1"])
    b = MemAdapter("b", 2, ["m2"])
    pool = ChannelPool([a, b], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    app = mk_app(pool, config={"anthropic_compat": {"default_model": "auto-router"}})
    r = TestClient(app).post("/v1/messages", json={
        "model": "claude-sonnet-4-5", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("未知模型落到 auto-router 虚拟池", r.status_code == 200, r.text[:200])
    check("虚拟池选中了 m1@a",
          r.headers.get("x-bridge-resolved-model") == "m1@a", dict(r.headers))
    check("上游拿到真实模型名 m1", a.last_body["model"] == "m1", a.last_body)
    rec = app.state.recent_buffer.snapshot(1)[0]
    check("最近请求统计到虚拟模型调用", rec.get("ok") is True, rec)
    check("适配器 token 统计已累计", a.stats()["prompt_tokens"] == 11, a.stats())


def t_config_validate():
    print("== A8 配置校验 anthropic_compat ==")
    base = {"host": "127.0.0.1", "port": 8090,
            "channels": [{"id": "a", "kind": "official", "priority": 1}],
            "model_pool": [{"id": "m1", "providers": ["a"], "enabled": True}]}
    cfg, errs, _ = validate_config(dict(base))
    check("缺省关闭/空别名", not errs and cfg.get("anthropic_compat") is not None and
          cfg["anthropic_compat"]["default_model"] == "" and
          cfg["anthropic_compat"]["model_aliases"] == {}, cfg.get("anthropic_compat"))
    cfg2, errs2, _ = validate_config(dict(base, anthropic_compat={
        "default_model": "auto-router",
        "model_aliases": {"claude-sonnet-4-5": "auto-router", "": "x"}}))
    check("合法映射保留", not errs2 and
          cfg2["anthropic_compat"]["model_aliases"] == {"claude-sonnet-4-5": "auto-router"} and
          cfg2["anthropic_compat"]["default_model"] == "auto-router",
          cfg2.get("anthropic_compat"))
    old = dict(base, anthropic_compat={"default_model": "auto-router",
                                       "model_aliases": {"claude-a": "m1"}})
    cfg3, errs3, _ = validate_config(dict(base), old_cfg=old)
    check("缺字段保留旧值", not errs3 and
          cfg3["anthropic_compat"]["default_model"] == "auto-router" and
          cfg3["anthropic_compat"]["model_aliases"] == {"claude-a": "m1"},
          cfg3.get("anthropic_compat"))
    _, errs4, _ = validate_config(dict(base, anthropic_compat="bad"))
    check("非对象报错", any("anthropic_compat" in e for e in errs4), errs4)


def t_misc_gate_and_models():
    print("== A10 停用门禁 / Claude Code 模型列表 ==")
    a = MemAdapter("a", 1, ["m1"])
    pool = mk_pool([a])
    # 兼容层显式 enabled=false -> 403 Anthropic error 体
    app_off = mk_app(pool, config={"anthropic_compat": {"enabled": False}})
    ro = TestClient(app_off).post("/v1/messages", json={
        "model": "m1", "max_tokens": 8,
        "messages": [{"role": "user", "content": "hi"}]})
    check("enabled=false -> 403", ro.status_code == 403, ro.status_code)
    check("403 是 Anthropic error 体",
          ro.json().get("type") == "error"
          and ro.json()["error"]["type"] == "permission_error", ro.json())
    # 停用门禁不影响 OpenAI 入口
    app_off.state.pool = pool
    roa = TestClient(app_off).post("/v1/chat/completions", json={
        "model": "m1", "messages": [{"role": "user", "content": "hi"}]})
    check("停用兼容层时 OpenAI 入口正常", roa.status_code == 200, roa.status_code)

    # /v1/models：带 anthropic-version 头返回 Anthropic 形态
    app = mk_app(pool)
    c = TestClient(app)
    ra = c.get("/v1/models", headers={"anthropic-version": "2023-06-01"})
    da = ra.json()
    check("Anthropic 形态模型列表",
          ra.status_code == 200 and "data" in da and "has_more" in da
          and "first_id" in da and "last_id" in da
          and da["data"][0]["type"] == "model" and "display_name" in da["data"][0], da)
    check("模型 id 列表与 OpenAI 入口一致",
          {m["id"] for m in da["data"]} == {"auto-router", "m1@a"}, [m["id"] for m in da["data"]])
    ro2 = c.get("/v1/models")
    check("不带版本头仍是 OpenAI 形态",
          ro2.json().get("object") == "list" and ro2.json()["data"][0]["object"] == "model",
          list(ro2.json().keys()))


def t_openai_compat_intact():
    print("== A9 OpenAI 入口未被破坏 ==")
    a = MemAdapter("a", 1, ["m1"])
    app = mk_app(mk_pool([a]))
    r = TestClient(app).post("/v1/chat/completions", json={
        "model": "m1", "messages": [{"role": "user", "content": "hi"}]})
    check("OpenAI 入口仍 200", r.status_code == 200, r.status_code)
    check("OpenAI 入口响应仍是 choices 形态",
          r.json().get("choices", [{}])[0].get("message", {}).get("content") == "你好世界",
          r.text[:200])


def main():
    t_request_map()
    t_response_map()
    t_stream_translate()
    t_http_nonstream()
    t_http_stream()
    t_auth_and_errors()
    t_count_tokens()
    t_virtual_and_pool()
    t_config_validate()
    t_misc_gate_and_models()
    t_openai_compat_intact()
    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
