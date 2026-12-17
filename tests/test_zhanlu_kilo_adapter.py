"""
Zhanlu 适配器回归测试：
  - 模型名解析（裸名 / modelID）
  - OpenAI messages -> Kilo parts 转换
  - 响应 -> OpenAI 格式 + token 口径（不把 agent 框架 cache 计入）
  - 流式 SSE 分片
  - Kilo HTTP 调用路径（fake _request，不发真实请求）

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_adapter.py
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

from zhanlu_kilo import ZhanluKiloAdapter  # noqa: E402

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
    return ZhanluKiloAdapter.from_config("zl", {
        "name": "Zhanlu test", "zl_path": "/nonexistent/zl.exe"})


def test_resolve():
    a = make_adapter()
    check("裸名解析", a._resolve("glm-5.3") == ("glm-5.3", "moma/glm-5.3"),
          str(a._resolve("glm-5.3")))
    check("原名解析", a._resolve("deepseek-v4.1-flash")[1] == "moma/deepseek-v4.1-flash")
    check("modelID 解析", a._resolve("moma/qwen3.6-35b-a3b")[0] == "qwen3.6-35b-a3b")
    check("未知模型", a._resolve("gpt-9") == (None, None))
    check("supports_model 真", a.supports_model("glm-5.3"))
    check("supports_model 假", not a.supports_model("gpt-9"))


def test_list_models():
    a = make_adapter()
    models = a.list_models()
    ids = [m["id"] for m in models]
    check("模型数量=5", len(models) == 5, str(ids))
    # 2026-12-15 起只报裸名，由资源池/aggregate_models 追加 @通道
    check("上报裸名与模型表一致", set(ids) == set(a.model_table), str(ids))
    check("裸名可解析", a._resolve(ids[0])[1] and "moma/" in a._resolve(ids[0])[1])
    check("owned_by=zhanlu", all(m["owned_by"] == "zhanlu" for m in models))


def test_messages_to_parts():
    parts = ZhanluKiloAdapter._messages_to_parts([
        {"role": "system", "content": "你是助手"},
        {"role": "user", "content": "你好"},
        {"role": "assistant", "content": "嗨"},
        {"role": "user", "content": "再问"},
    ])
    check("system 合并到首条 user", "你是助手" in parts[0]["text"] and "你好" in parts[0]["text"],
          json.dumps(parts, ensure_ascii=False))
    check("assistant 有标注", parts[1]["text"].startswith("[上一轮助手回复]"))
    check("四轮变三条", len(parts) == 3, str(len(parts)))

    p2 = ZhanluKiloAdapter._messages_to_parts([
        {"role": "user", "content": [{"type": "text", "text": "A"}, {"type": "text", "text": "B"}]}])
    check("list content 取文本", p2[0]["text"] == "A\nB", str(p2))


def test_multimodal_parts():
    """图片/音频必须转成 Kilo file part，不能被静默丢弃。"""
    png = "data:image/png;base64,iVBORw0KGgo="
    parts = ZhanluKiloAdapter._messages_to_parts([
        {"role": "user", "content": [
            {"type": "text", "text": "这张图是什么"},
            {"type": "image_url", "image_url": {"url": png}},
        ]},
    ])
    check("文本 part 保留", parts[0]["type"] == "text" and parts[0]["text"] == "这张图是什么",
          json.dumps(parts, ensure_ascii=False))
    check("追加 file part", len(parts) == 2 and parts[1]["type"] == "file",
          json.dumps(parts, ensure_ascii=False))
    check("mime 从 data URI 推断", parts[1]["mime"] == "image/png"
          and parts[1]["filename"] == "image.png" and parts[1]["url"] == png, parts[1])

    jpg = "data:image/jpeg;base64,/9j/4AAQ"
    audio = {"type": "input_audio", "input_audio": {"data": "AAAA", "format": "wav"}}
    p2 = ZhanluKiloAdapter._messages_to_parts([
        {"role": "user", "content": "上一轮"},
        {"role": "assistant", "content": "好"},
        {"role": "user", "content": [
            {"type": "text", "text": "看图听音"},
            {"type": "image_url", "image_url": {"url": jpg}},
            audio,
        ]},
    ])
    files = [p for p in p2 if p.get("type") == "file"]
    check("两种附件都转发", len(files) == 2, json.dumps(files, ensure_ascii=False))
    check("jpeg mime/扩展名", files[0]["mime"] == "image/jpeg"
          and files[0]["filename"] == "image.jpg", files[0])
    check("音频转 data URI", files[1]["mime"] == "audio/wav"
          and files[1]["url"] == "data:audio/wav;base64,AAAA", files[1])
    check("附件在文本之后", [p["type"] for p in p2][-2:] == ["file", "file"], p2)

    p3 = ZhanluKiloAdapter._messages_to_parts([
        {"role": "user", "content": [{"type": "image_url",
                                      "image_url": {"url": "https://x.test/a.png"}}]}])
    check("http 图片也转发", any(p.get("type") == "file" and p["mime"] == "image/png"
                                 for p in p3), p3)
    # 纯文本路径必须与改动前完全一致
    plain = ZhanluKiloAdapter._messages_to_parts([
        {"role": "user", "content": [{"type": "text", "text": "纯文本"}]}])
    check("纯文本路径不变", plain == [{"type": "text", "text": "纯文本"}], plain)


def test_strip_progress():
    """进度走 content 通道后会被 Trae 当正文回传；必须剥离标记段，不污染 Kilo 上下文。"""
    b, e = "<!--zl-progress-->", "<!--/zl-progress-->"
    # 单段包裹：只留真实正文
    s = b + "\n[执行] bash\n$ dir\n" + e + "\n这是真实回答"
    check("剥离单段进度", ZhanluKiloAdapter._strip_progress(s).strip() == "这是真实回答",
          repr(ZhanluKiloAdapter._strip_progress(s)))
    # 多段
    s2 = "开头" + b + "进度1" + e + "中间" + b + "进度2" + e + "结尾"
    check("剥离多段进度", ZhanluKiloAdapter._strip_progress(s2) == "开头中间结尾",
          repr(ZhanluKiloAdapter._strip_progress(s2)))
    # 未闭合（客户端截断）：丢标记后全部
    check("未闭合丢到末尾", ZhanluKiloAdapter._strip_progress("真实" + b + "残留进度") == "真实")
    # 无标记原样
    check("无标记原样", ZhanluKiloAdapter._strip_progress("普通回答") == "普通回答")
    # 端到端：回传历史里的进度被剥离，不进 parts
    parts = ZhanluKiloAdapter._messages_to_parts([
        {"role": "user", "content": "继续"},
        {"role": "assistant", "content": b + "[执行] bash" + e + "\n真实上轮回复"},
    ])
    joined = " ".join(p["text"] for p in parts)
    check("回传历史不含进度", "[执行]" not in joined and "真实上轮回复" in joined, joined)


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
        {"model": "deepseek-v4.1-flash",
         "messages": [{"role": "user", "content": "hi"}]}, stream=False)
    check("文本提取", resp["choices"][0]["message"]["content"] == "收到")
    check("prompt=input 仅本轮", usage["prompt_tokens"] == 364, str(usage))
    check("completion=output", usage["completion_tokens"] == 3, str(usage))
    check("不含 agent cache", usage["total_tokens"] == 367, str(usage))
    check("source_model", "moma/" in source, source)


def test_stream_sse():
    gen = ZhanluKiloAdapter._sse_chunks("hello world", "moma/glm-5.3")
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
        if method == "POST":
            captured["method"], captured["path"], captured["payload"] = method, path, payload
        return {"info": {"tokens": {"input": 1, "output": 1}},
                "parts": [{"type": "text", "text": "ok"}]}
    a._request = fake_request
    a.chat({"model": "glm-5.3-flash",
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
    test_multimodal_parts()
    test_strip_progress()
    test_usage口径()
    test_stream_sse()
    test_roundtrip_payload()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
