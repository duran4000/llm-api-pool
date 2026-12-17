"""
_zhanlu_filter_chunks 回归测试（去重 + 帧完整性）：

  F1 drop_reasoning=False 时原样保留所有帧
  F2 drop_reasoning=True 时剔除 reasoning 帧，保留 content / [DONE] / 注释帧
  F3 统计：reasoning_parts 无论是否 drop 都累计（rc_trace 口径不变）
  F4 半帧跨 chunk 拼接不丢
  F5 usage 帧保留且 token 累计

背景：2026-12-14 实测发现心跳实时进度已推 reasoning 后，结果里的 reasoning 分片
仍重复出现——根因是 yield chunk 在循环外、跳过只作用于内层解析。抽成纯函数并固化。

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_filter.py
"""
import json
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

from routes import _zhanlu_filter_chunks, _zhanlu_display_model  # noqa: E402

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


def frame(delta, usage=None):
    obj = {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
    if usage:
        obj["usage"] = usage
    return ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8")


CHUNKS = [
    frame({"role": "assistant", "content": ""}),
    frame({"reasoning_content": "思考分片A"}),
    frame({"reasoning_content": "思考分片B"}),
    frame({"content": "正文一"}),
    frame({"content": "正文二"}),
    frame({}, "stop") if False else ("data: " + json.dumps(
        {"choices": [{"delta": {}, "finish_reason": "stop"}]}) + "\n\n").encode("utf-8"),
    b"data: [DONE]\n\n",
]


def collect(chunks, drop):
    usage = {"prompt_tokens": 0, "completion_tokens": 0}
    comp, reas = [], []
    out = b"".join(_zhanlu_filter_chunks(chunks, drop, usage, comp, reas))
    return out, usage, comp, reas


def test_no_drop():
    out, usage, comp, reas = collect(CHUNKS, False)
    check("F1 不去重保留 reasoning", "思考分片A" in out.decode())
    check("F1 保留正文", "正文一" in out.decode() and "正文二" in out.decode())
    check("F1 保留 DONE", "[DONE]" in out.decode())
    check("F3 统计累计 reasoning", reas == ["思考分片A", "思考分片B"], str(reas))
    check("F3 统计累计正文", comp == ["正文一", "正文二"], str(comp))


def test_drop():
    out, usage, comp, reas = collect(CHUNKS, True)
    txt = out.decode()
    check("F2 剔除 reasoning", "思考分片A" not in txt and "思考分片B" not in txt)
    check("F2 保留正文", "正文一" in txt and "正文二" in txt)
    check("F2 保留 DONE", "[DONE]" in txt)
    check("F3 去重时统计仍累计", reas == ["思考分片A", "思考分片B"], str(reas))


def test_usage_and_half_frame():
    u = frame({"content": "a"}, {"prompt_tokens": 10, "completion_tokens": 5})
    # 把一个 chunk 拆成两半，验证跨 chunk 拼接
    raw = u
    mid = len(raw) // 2
    chunks = [raw[:mid], raw[mid:], b"data: [DONE]\n\n"]
    out, usage, comp, reas = collect(chunks, False)
    check("F4 半帧拼接内容完整", "a" in out.decode(), out.decode())
    check("F5 usage token 累计", usage["prompt_tokens"] == 10
          and usage["completion_tokens"] == 5, str(usage))
    check("F4 DONE 保留", "[DONE]" in out.decode())


def model_frame(model, delta):
    obj = {"model": model,
           "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
    return ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8")


def test_display_model():
    """F6 伪装推理模型名：仅 zhanlu 流式帧 model 字段被替换，内容与统计不变。"""
    import routes
    chunks = [model_frame("deepseek-v4.1-flash", {"content": "正文"}),
              model_frame("deepseek-v4.1-flash", {"reasoning_content": "思考"}),
              b"data: [DONE]\n\n"]
    usage = {"prompt_tokens": 0, "completion_tokens": 0}
    comp, reas = [], []
    out = b"".join(_zhanlu_filter_chunks(chunks, False, usage, comp, reas,
                                         display_model="deepseek-reasoner"))
    txt = out.decode()
    check("F6 model 被替换", '"model": "deepseek-reasoner"' in txt
          and "deepseek-v4.1-flash" not in txt, txt[:200])
    check("F6 正文/思考保留", "正文" in txt and "思考" in txt)
    check("F6 DONE 保留", "[DONE]" in txt)
    check("F6 统计不受影响", comp == ["正文"] and reas == ["思考"])

    # display_model=None 时不改 model
    usage2 = {"prompt_tokens": 0, "completion_tokens": 0}
    out2 = b"".join(_zhanlu_filter_chunks(chunks, False, usage2, [], [],
                                          display_model=None))
    check("F6 不传 display_model 则原样", "deepseek-v4.1-flash" in out2.decode())

    # 开关为空串 → 回退真实 model
    old = routes.ZHANLU_THINKING_MODEL_NAME
    try:
        routes.ZHANLU_THINKING_MODEL_NAME = ""
        check("F6 空串回退真实名",
              _zhanlu_display_model("deepseek-v4.1-flash") == "deepseek-v4.1-flash")
        routes.ZHANLU_THINKING_MODEL_NAME = "deepseek-reasoner"
        check("F6 非空返回伪装名",
              _zhanlu_display_model("real") == "deepseek-reasoner")
    finally:
        routes.ZHANLU_THINKING_MODEL_NAME = old


def id_frame(frame_id, delta):
    obj = {"id": frame_id, "model": "m",
           "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
    return ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8")


def test_stream_id():
    """F7 整条流统一 id：结果帧 id 被替换为 stream_id，进度帧在心跳函数里复用同一值。"""
    chunks = [id_frame("chatcmpl-old1", {"content": "正文"}),
              id_frame("chatcmpl-old2", {"reasoning_content": "思考"}),
              b"data: [DONE]\n\n"]
    usage = {"prompt_tokens": 0, "completion_tokens": 0}
    const = "chatcmpl-fixed123456"
    out = b"".join(_zhanlu_filter_chunks(chunks, False, usage, [], [],
                                         stream_id=const))
    ids = [json.loads(l[6:])["id"] for l in out.decode().splitlines()
           if l.startswith("data: ") and "[DONE]" not in l]
    check("F7 结果帧 id 全部统一", ids == [const, const], str(ids))
    check("F7 正文/思考保留", "正文" in out.decode() and "思考" in out.decode())
    check("F7 DONE 保留", "[DONE]" in out.decode())

    # 不传 stream_id 时原样保留
    usage2 = {"prompt_tokens": 0, "completion_tokens": 0}
    out2 = b"".join(_zhanlu_filter_chunks(chunks, False, usage2, [], []))
    check("F7 不传 stream_id 则原样", "chatcmpl-old1" in out2.decode())

    # 心跳函数：进度帧复用 stream_id（静态检查，防止改回随机 id）
    import inspect
    import routes
    src = inspect.getsource(routes._zhanlu_stream_with_heartbeat)
    check("F7 进度帧用统一 stream_id",
          "stream_id = \"chatcmpl-\"" in src
          and "\"id\": stream_id" in src
          and "uuid.uuid4" not in src.split("def _progress_frame")[1].split("chat_task")[0])


def main():
    print("=== zhanlu chunk filter tests ===")
    test_no_drop()
    test_drop()
    test_usage_and_half_frame()
    test_display_model()
    test_stream_id()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
