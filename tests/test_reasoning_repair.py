"""reasoning_content 回传补齐回归测试（纯内存，无真实网络）。

验证：会话里出现过非空 reasoning_content 时，给所有缺失的 assistant 补空字符串；
纯文本会话零影响；不污染路由层原始 body（切通道重试会复用）。

运行：C:/Python314/python.exe tests/test_reasoning_repair.py
"""
import json
import os
import sys
import tempfile

APP = os.path.join(os.path.dirname(__file__), "..", "app")
sys.path.insert(0, APP)
sys.path.insert(0, os.path.join(APP, "adapters"))

import official as _mod  # noqa: E402
from official import OfficialAdapter, ensure_reasoning_content  # noqa: E402

# 测试日志写临时文件，绝不污染线上 logs/reasoning_repair.jsonl
_tmp_log = os.path.join(tempfile.gettempdir(), "test_reasoning_repair.jsonl")
_mod.REPAIR_LOG_PATH = _tmp_log
if os.path.exists(_tmp_log):
    os.remove(_tmp_log)

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS ", name)
    else:
        FAIL += 1
        print("  FAIL ", name, extra)


def main():
    print("== R1 纯文本会话不触碰 ==")
    msgs = [
        {"role": "system", "content": "sys"},
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "hello"},
        {"role": "user", "content": "again"},
    ]
    check("无需补齐", ensure_reasoning_content(msgs) is False)
    check("消息原样", all("reasoning_content" not in m for m in msgs))

    print("== R2 只有空 rc 也不触发 ==")
    msgs2 = [
        {"role": "assistant", "content": "a", "reasoning_content": ""},
        {"role": "assistant", "content": "b"},
    ]
    check("空串不算进过 thinking", ensure_reasoning_content(msgs2) is False)

    print("== R3 混合历史：缺失的补全、已有的不动 ==")
    msgs3 = [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "old", "tool_calls": []},
        {"role": "tool", "content": "x"},
        {"role": "assistant", "content": "new", "reasoning_content": "real reasoning"},
        {"role": "user", "content": "ping"},
    ]
    check(" detected", ensure_reasoning_content(msgs3) is True)
    check("缺失的补空串", msgs3[1]["reasoning_content"] == "")
    check("已有 rc 不变", msgs3[3]["reasoning_content"] == "real reasoning")
    check("tool 消息不加字段", "reasoning_content" not in msgs3[2])
    check("user 消息不加字段", "reasoning_content" not in msgs3[4])
    check("重复调用幂等", ensure_reasoning_content(msgs3) is False)

    print("== R4 chat 转发前补齐且不污染原始 body ==")
    captured = {}

    class FakeResp:
        status_code = 200

        def json(self):
            return {"choices": [{"message": {"role": "assistant", "content": "ok"}}],
                    "usage": {"prompt_tokens": 1, "completion_tokens": 1}}

        def close(self):
            pass

    class FakeSession:
        def post(self, url, headers, json, timeout, stream):
            captured["payload"] = json
            return FakeResp()

    a = OfficialAdapter("t", "t", 1, "sk-test", "https://api.deepseek.com/v1")
    a._tls.session = FakeSession()
    body = {"model": "deepseek-flash", "messages": [
        {"role": "assistant", "content": "old"},
        {"role": "assistant", "content": "new", "reasoning_content": "real"},
    ]}

    print("== R5 开关关闭时不补齐（诊断期）==")
    import official as _mod
    _old = _mod.REASONING_REPAIR_ENABLED
    _mod.REASONING_REPAIR_ENABLED = False
    captured.clear()
    a.chat(body, stream=False)
    check("关闭时转发体不补", "reasoning_content" not in captured["payload"]["messages"][0])

    print("== R6 开关打开时补齐、不污染 body ==")
    _mod.REASONING_REPAIR_ENABLED = True
    captured.clear()
    a.chat(body, stream=False)
    sent = captured["payload"]
    check("打开后转发体已补齐", sent["messages"][0]["reasoning_content"] == "")
    check("原始 body 未被污染", "reasoning_content" not in body["messages"][0])
    check("pool_channel 被移除", "pool_channel" not in sent)

    print("== R7 补齐写观测日志（只记条数，不记正文）==")
    check("日志已生成", os.path.exists(_tmp_log))
    lines = open(_tmp_log, encoding="utf-8").read().splitlines() if os.path.exists(_tmp_log) else []
    check("日志记录一条", len(lines) == 1, lines)
    if lines:
        rec = json.loads(lines[0])
        check("记了补齐条数", rec.get("n_repaired") == 1, rec)
        check("记了消息总数", rec.get("n_messages") == 2, rec)
        check("不记正文", "real" not in lines[0] and "old" not in lines[0] and "new" not in lines[0], lines[0])
        check("只记约定字段", set(rec.keys()) == {"time", "model", "n_repaired", "n_messages"}, rec)
    _mod.REASONING_REPAIR_ENABLED = _old

    print("== R8 全无 rc 的历史：force=False 不补，force=True 补（23:16 漏洞）==")
    all_missing = [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "a"},
        {"role": "assistant", "content": "b"},
        {"role": "user", "content": "ping"},
    ]
    check("旧判据漏掉", ensure_reasoning_content([dict(m) for m in all_missing]) is False)
    check("force 补上", ensure_reasoning_content([dict(m) for m in all_missing], force=True) is True)
    forced = [dict(m) for m in all_missing]
    ensure_reasoning_content(forced, force=True)
    check("两条都补空串", all(m["reasoning_content"] == "" for m in forced if m["role"] == "assistant"))

    print("== R9 DeepSeek 通道强制补、其他通道维持旧判据 ==")
    _mod.REASONING_REPAIR_ENABLED = True
    deep_body = {"model": "deepseek-v4-pro", "messages": [dict(m) for m in all_missing]}
    captured.clear()
    a_ds = OfficialAdapter("deepseek-api", "deepseek", 1, "sk-test", "https://api.deepseek.com/v1")
    a_ds._tls.session = FakeSession()
    a_ds.chat(deep_body, stream=False)
    check("DeepSeek 通道补了", captured["payload"]["messages"][1]["reasoning_content"] == "")
    captured.clear()
    a_other = OfficialAdapter("minimax", "minimax", 1, "sk-test", "https://api.minimax.io/v1")
    a_other._tls.session = FakeSession()
    a_other.chat({"model": "m2", "messages": [dict(m) for m in all_missing]}, stream=False)
    check("非 DeepSeek 通道不强制补", "reasoning_content" not in captured["payload"]["messages"][1])
    _mod.REASONING_REPAIR_ENABLED = _old

    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
