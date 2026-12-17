"""
Zhanlu reasoning 映射回归测试：
  - Kilo parts 里 type=reasoning 被提取（含多段拼接、忽略空文本）
  - 流式 SSE：reasoning 以 delta.reasoning_content 先于正文发出，拼接后与原文一致
  - 心跳分支原样转发该 field（routes 只读 delta，不改字段）→ 这里固化 chunk 结构
  - 非流式 message 带 reasoning_content
  - 无 reasoning 时不产生 reasoning_content 字段（兼容 Thinking 非模型）
  - token 口径不变：step-finish 的 reasoning token 不并入 completion

结构依据：2026-12-14 抓取的真实 zhanlu 会话库 part：
  {"type":"reasoning","text":"用户只说了 hi...","time":{...}}
  {"type":"text","text":"你好，我是湛卢...","time":{...}}

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_reasoning.py
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

from zhanlu_kilo import ZhanluKiloAdapter  # noqa: E402
from base import UpstreamError  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS", name)
    else:
        FAIL += 1
        print("  FAIL", name, detail)


def deltas_of(raw):
    """把 SSE 原始 bytes 解析成 delta 列表。"""
    out = []
    for line in raw.decode("utf-8").splitlines():
        if not line.startswith("data: ") or "[DONE]" in line:
            continue
        obj = json.loads(line[6:])
        out.append(obj["choices"][0]["delta"])
    return out


def test_extract_reasoning():
    data = {"parts": [
        {"type": "step-start"},
        {"type": "reasoning", "text": "第一段思考。"},
        {"type": "text", "text": "正文"},
        {"type": "reasoning", "text": "第二段思考。"},
        {"type": "reasoning", "text": ""},
        {"type": "step-finish"},
    ]}
    got = ZhanluKiloAdapter._extract_reasoning(data)
    check("多段 reasoning 顺序拼接", got == "第一段思考。第二段思考。", repr(got))
    check("无 reasoning 返回空串", ZhanluKiloAdapter._extract_reasoning(
        {"parts": [{"type": "text", "text": "x"}]}) == "")
    check("parts 为空返回空串", ZhanluKiloAdapter._extract_reasoning({}) == "")

    # 真实根因：GET /session/{sid}/message 返回消息 list，多轮 reasoning 散在各条
    history = [
        {"info": {"role": "user"}, "parts": [{"type": "text", "text": "删文件"}]},
        {"info": {"role": "assistant"}, "parts": [
            {"type": "step-start"},
            {"type": "reasoning", "text": "先确认路径。"},
            {"type": "tool"}, {"type": "step-finish"}]},
        {"info": {"role": "assistant"}, "parts": [
            {"type": "step-start"},
            {"type": "reasoning", "text": "删除成功，收尾。"},
            {"type": "text", "text": "DONE"}, {"type": "step-finish"}]},
    ]
    got = ZhanluKiloAdapter._extract_reasoning(history)
    check("多轮历史 reasoning 汇总", got == "先确认路径。删除成功，收尾。", repr(got))


def test_chat_uses_history_for_reasoning():
    """核心回归：chat 走 GET 拿完整历史，POST 只回最后一条也要拿到中间 reasoning。"""
    a = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent/zl.exe"})
    post_result = {"info": {"tokens": {"input": 10, "output": 3, "reasoning": 10}},
                   "parts": [{"type": "step-start"}, {"type": "text", "text": "DONE"},
                             {"type": "step-finish"}]}
    history = [
        {"info": {"role": "user"}, "parts": [{"type": "text", "text": "删文件"}]},
        {"info": {"role": "assistant"}, "parts": [
            {"type": "reasoning", "text": "中间轮次思考一"}, {"type": "tool"}]},
        {"info": {"role": "assistant"}, "parts": [
            {"type": "reasoning", "text": "中间轮次思考二"}, {"type": "text", "text": "DONE"}]},
    ]
    a._ensure_server = lambda: ("http://127.0.0.1:1", "Basic x")
    a._new_session = lambda base, auth: {"id": "ses_test"}
    calls = []
    def fake_request(method, path, payload=None, **kw):
        calls.append((method, path))
        if method == "POST":
            return post_result
        if method == "GET" and path.endswith("/message"):
            return history
        raise AssertionError("unexpected %s %s" % (method, path))
    a._request = fake_request
    result, _, usage = a.chat(
        {"model": "deepseek-v4.1-flash",
         "messages": [{"role": "user", "content": "hi"}]}, stream=True)
    ds = deltas_of(b"".join(result))
    rtext = "".join(d["reasoning_content"] for d in ds if "reasoning_content" in d)
    check("GET 历史被调用", any(m == "GET" and p.endswith("/message") for m, p in calls),
          str(calls))
    check("中间轮次 reasoning 都拿到", rtext == "中间轮次思考一中间轮次思考二", repr(rtext))
    check("正文仍是 POST 最后一条", "".join(d.get("content", "") for d in ds) == "DONE")
    check("token 口径不变", usage["completion_tokens"] == 3, str(usage))


def test_chat_history_failure_falls_back():
    """GET 历史失败时退回单条 result 提取，不影响主流程。"""
    a = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent/zl.exe"})
    post_result = {"info": {"tokens": {"input": 1, "output": 1}},
                   "parts": [{"type": "reasoning", "text": "兜底思考"},
                             {"type": "text", "text": "ok"}]}
    a._ensure_server = lambda: ("http://127.0.0.1:1", "Basic x")
    a._new_session = lambda base, auth: {"id": "ses_test"}
    def fake_request(method, path, payload=None, **kw):
        if method == "POST":
            return post_result
        raise UpstreamError("upstream_unavailable", "GET failed")
    a._request = fake_request
    result, _, _ = a.chat(
        {"model": "deepseek-v4.1-flash",
         "messages": [{"role": "user", "content": "hi"}]}, stream=True)
    ds = deltas_of(b"".join(result))
    rtext = "".join(d["reasoning_content"] for d in ds if "reasoning_content" in d)
    check("GET 失败仍拿到兜底 reasoning", rtext == "兜底思考", repr(rtext))


def test_stream_reasoning_order_and_content():
    reasoning = "用户只说了 hi，我应该简短回应。这是第二段，用来验证多切片拼接是否正确无丢失。"
    text = "你好，我是湛卢。有什么开发或安全相关的工作需要我处理？"
    raw = b"".join(ZhanluKiloAdapter._sse_chunks(text, "moma/deepseek-v4.1-flash", reasoning))
    ds = deltas_of(raw)

    rseq = "".join(d["reasoning_content"] for d in ds if "reasoning_content" in d)
    cseq = "".join(d.get("content", "") for d in ds if d.get("content"))
    check("reasoning 拼接与原文一致", rseq == reasoning, repr(rseq))
    check("正文拼接与原文一致", cseq == text, repr(cseq))

    first_r = next(i for i, d in enumerate(ds) if "reasoning_content" in d)
    first_c = next(i for i, d in enumerate(ds) if d.get("content"))
    check("reasoning 先于正文", first_r < first_c, f"r@{first_r} c@{first_c}")
    check("有 DONE", raw.decode().rstrip().endswith("data: [DONE]"))


def test_stream_without_reasoning():
    """无思考内容时不产生 reasoning_content 字段（兼容非 Thinking 模型）。"""
    raw = b"".join(ZhanluKiloAdapter._sse_chunks("hello world", "moma/glm-5.3"))
    ds = deltas_of(raw)
    check("无 reasoning 字段", all("reasoning_content" not in d for d in ds))
    check("正文仍在", "".join(d.get("content", "") for d in ds) == "hello world")


def test_chat_stream_carries_reasoning():
    """chat(stream=True) 把 result 的 reasoning 透传进 SSE。"""
    a = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent/zl.exe"})
    fake = {"info": {"tokens": {"input": 10, "output": 5, "reasoning": 10}},
            "parts": [
                {"type": "reasoning", "text": "思考：先确认问题。"},
                {"type": "text", "text": "回答：已确认。"},
            ]}
    a._ensure_server = lambda: ("http://127.0.0.1:1", "Basic x")
    a._new_session = lambda base, auth: {"id": "ses_test"}
    a._request = lambda *args, **kw: fake
    result, source, usage = a.chat(
        {"model": "deepseek-v4.1-flash",
         "messages": [{"role": "user", "content": "hi"}]}, stream=True)
    ds = deltas_of(b"".join(result))
    check("chat 流带 reasoning", "".join(
        d["reasoning_content"] for d in ds if "reasoning_content" in d) == "思考：先确认问题。")
    check("chat 流正文正确", "".join(d.get("content", "") for d in ds) == "回答：已确认。")
    check("token 口径不变 completion=output", usage["completion_tokens"] == 5, str(usage))


def test_chat_nonstream_carries_reasoning():
    a = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent/zl.exe"})
    fake = {"info": {"tokens": {"input": 10, "output": 5, "reasoning": 10}},
            "parts": [
                {"type": "reasoning", "text": "真实抓取的思考文本"},
                {"type": "text", "text": "你好，我是湛卢"},
                {"type": "step-finish", "tokens": {"total": 25, "input": 10, "output": 5,
                                                   "reasoning": 10}},
            ]}
    a._ensure_server = lambda: ("http://127.0.0.1:1", "Basic x")
    a._new_session = lambda base, auth: {"id": "ses_test"}
    a._request = lambda *args, **kw: fake
    resp, _, usage = a.chat(
        {"model": "deepseek-v4.1-flash",
         "messages": [{"role": "user", "content": "hi"}]}, stream=False)
    msg = resp["choices"][0]["message"]
    check("非流式 reasoning_content", msg.get("reasoning_content") == "真实抓取的思考文本",
          str(msg))
    check("非流式 content 仍是正文", msg.get("content") == "你好，我是湛卢", str(msg))
    check("completion 不含 reasoning token", usage["completion_tokens"] == 5, str(usage))


def main():
    print("=== zhanlu reasoning mapping tests ===")
    test_extract_reasoning()
    test_chat_uses_history_for_reasoning()
    test_chat_history_failure_falls_back()
    test_stream_reasoning_order_and_content()
    test_stream_without_reasoning()
    test_chat_stream_carries_reasoning()
    test_chat_nonstream_carries_reasoning()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
