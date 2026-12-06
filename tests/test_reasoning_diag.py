"""reasoning_content 400 诊断回归测试（纯内存，无真实网络）。

验证：只在报错时落盘、只记消息结构不记正文、正确标出缺字段的 assistant 消息。

运行：C:/Python314/python.exe tests/test_reasoning_diag.py
"""
import json
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import routes  # noqa: E402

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
    print("== D1 正常请求不落盘 ==")
    with tempfile.TemporaryDirectory() as td:
        routes.REASONING_DIAG_PATH = Path(td) / "diag.jsonl"
        routes._diag_reasoning_content(
            {"messages": [{"role": "user", "content": "hi"}]}, "ok", "x@y")
        check("无报错不写文件", not routes.REASONING_DIAG_PATH.exists())

    print("== D2 reasoning 报错记结构、不记正文 ==")
    body = {"messages": [
        {"role": "user", "content": "SECRET_USER_TEXT"},
        {"role": "assistant", "content": "SECRET_A", "tool_calls": [{"id": "1"}]},
        {"role": "assistant", "content": "SECRET_B",
         "reasoning_content": "SECRET_REASONING"},
        {"role": "tool", "content": "SECRET_TOOL"},
    ]}
    with tempfile.TemporaryDirectory() as td:
        routes.REASONING_DIAG_PATH = Path(td) / "diag.jsonl"
        routes._diag_reasoning_content(
            body, "The `reasoning_content` in the thinking mode must be passed back",
            "deepseek-flash@deepseek-api")
        check("文件已生成", routes.REASONING_DIAG_PATH.exists())
        rec = json.loads(routes.REASONING_DIAG_PATH.read_text(encoding="utf-8").strip())
        check("消息条数正确", rec["n_messages"] == 4, rec["n_messages"])
        check("标出缺字段的 assistant 下标", rec["assistant_missing_rc"] == [1],
              rec["assistant_missing_rc"])
        check("第2条 reasoning 长度已记", rec["messages"][2]["rc"] == len("SECRET_REASONING"),
              rec["messages"][2]["rc"])
        check("tool_calls 数已记", rec["messages"][1]["tool_calls"] == 1,
              rec["messages"][1]["tool_calls"])
        raw = routes.REASONING_DIAG_PATH.read_text(encoding="utf-8")
        check("正文不落盘", all(s not in raw for s in
              ("SECRET_USER_TEXT", "SECRET_A", "SECRET_B", "SECRET_REASONING", "SECRET_TOOL")))

    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
