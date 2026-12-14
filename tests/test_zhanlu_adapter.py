"""
Zhanlu 适配器回归测试：
  - 模型名解析（zhanlu- 前缀 / 原名 / modelID）
  - OpenAI messages -> Kilo parts 转换
  - 响应 -> OpenAI 格式 + token 口径（不把 agent 框架 cache 计入）
  - 流式 SSE 分片
  - Kilo HTTP 调用路径（fake _request，不发真实请求）

运行：C:/Python314/python.exe tests/test_zhanlu_adapter.py
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

from zhanlu import ZhanluAdapter  # noqa: E402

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


def make_adapter():
    return ZhanluAdapter.from_config("zl", {
        "name": "Zhanlu test", "zl_path": "/nonexistent/zl.exe"})


def test_resolve():
    a = make_adapter()
    check("前缀名解析", a._resolve("zhanlu-glm-5.3") == ("glm-5.3", "moma/glm-5.3"),
          str(a._resolve("zhanlu-glm-5.3")))
    check("原名解析", a._resolve("deepseek-v4.1-flash")[1] == "moma/deepseek-v4.1-flash")
    check("modelID 解析", a._resolve("moma/qwen3.6-35b-a3b")[0] == "qwen3.6-35b-a3b")
    check("未知模型", a._resolve("gpt-9") == (None, None))
    check("supports_model 真", a.supports_model("zhanlu-glm-5.3"))
    check("supports_model 假", not a.supports_model("gpt-9"))


def test_list_models():
    a = make_adapter()
    models = a.list_models()
    ids = [m["id"] for m in models]
    check("模型数量=5", len(models) == 5, str(ids))
    check("全部带前缀", all(m["id"].startswith("zhanlu-") for m in models), str(ids))
    check("owned_by=zhanlu", all(m["owned_by"] == "zhanlu" for m in models))


def test_messages_to_parts():
    parts = ZhanluAdapter._messages_to_parts([
        {"role": "system", "content": "你是助手"},
        {"role": "user", "content": "你好"},
        {"role": "assistant", "content": "嗨"},
        {"role": "user", "content": "再问"},
    ])
    check("system 合并到首条 user", "你是助手" in parts[0]["text"] and "你好" in parts[0]["text"],
          json.dumps(parts, ensure_ascii=False))
    check("assistant 有标注", parts[1]["text"].startswith("[上一轮助手回复]"))
    check("四轮变三条", len(parts) == 3, str(len(parts)))

    p2 = ZhanluAdapter._messages_to_parts([
        {"role": "user", "content": [{"type": "text", "text": "A"}, {"type": "text", "text": "B"}]}])
    check("list content 取文本", p2[0]["text"] == "A\nB", str(p2))


def test_usage口径():
    a = make_adapter()
    fake_result = {
        "info": {"modelID": "moma/deepseek-v4.1-flash", "finish": "stop",
                 "tokens": {"total": 21231, "input": 364, "output": 3,
                            "reasoning": 0,
                            "cache": {"write": 0, "read": 20864}}},
        "parts": [{"type": "step-start"},
                  {"type": "text", "text": "收到"},
                  {"type": "step-finish", "tokens": {"total": 21231, "input": 364, "output": 3},
                   "breakdown": {"system": 4546, "skills": 5314, "tools": 10490}}],
    }
    a._ensure_server = lambda: ("http://127.0.0.1:1", "Basic x")
    a._new_session = lambda base, auth: {"id": "ses_test"}
    a._request = lambda *args, **kw: fake_result
    resp, source, usage = a.chat(
        {"model": "zhanlu-deepseek-v4.1-flash",
         "messages": [{"role": "user", "content": "hi"}]}, stream=False)
    check("文本提取", resp["choices"][0]["message"]["content"] == "收到")
    check("prompt=input 仅本轮", usage["prompt_tokens"] == 364, str(usage))
    check("completion=output", usage["completion_tokens"] == 3, str(usage))
    check("不含 agent cache", usage["total_tokens"] == 367, str(usage))
    check("source_model", "moma/" in source, source)


def test_stream_sse():
    gen = ZhanluAdapter._sse_chunks("hello world", "moma/glm-5.3")
    chunks = list(gen)
    raw = b"".join(chunks).decode("utf-8")
    check("SSE 有 DONE", raw.rstrip().endswith("data: [DONE]"))
    check("SSE 有 chunk", "chat.completion.chunk" in raw)
    check("多分片", raw.count("data: ") >= 4, str(raw.count("data: ")))
    joined = "".join(
        json.loads(line[6:])["choices"][0]["delta"].get("content", "")
        for line in raw.splitlines() if line.startswith("data: ") and "[DONE]" not in line)
    check("内容拼接一致", joined == "hello world", joined)


def test_roundtrip_payload():
    """确认 chat 发给 Kilo 的 payload 结构正确。"""
    a = make_adapter()
    captured = {}
    a._ensure_server = lambda: ("http://127.0.0.1:1", "Basic x")
    a._new_session = lambda base, auth: {"id": "ses_test"}
    def fake_request(method, path, payload=None, **kw):
        captured["method"], captured["path"], captured["payload"] = method, path, payload
        return {"info": {"tokens": {"input": 1, "output": 1}},
                "parts": [{"type": "text", "text": "ok"}]}
    a._request = fake_request
    a.chat({"model": "zhanlu-glm-5.3-flash",
            "messages": [{"role": "user", "content": "测试"}]}, stream=False)
    check("POST message", captured.get("method") == "POST"
          and captured.get("path") == "/session/ses_test/message", str(captured.get("path")))
    p = captured.get("payload") or {}
    check("providerID=zhanlu", (p.get("model") or {}).get("providerID") == "zhanlu")
    check("modelID 映射", (p.get("model") or {}).get("modelID") == "moma/glm-5.3-flash")
    check("variant=none", p.get("variant") == "none")
    check("parts 有文本", bool(p.get("parts")))


def main():
    print("=== zhanlu adapter tests ===")
    test_resolve()
    test_list_models()
    test_messages_to_parts()
    test_usage口径()
    test_stream_sse()
    test_roundtrip_payload()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
