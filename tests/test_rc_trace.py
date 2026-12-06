"""reasoning_content 时序诊断回归测试（纯内存，无真实网络）。

验证：内容指纹稳定、请求/响应快照正确、丢字段能被配对抓出、不记正文。

运行：C:/Python314/python.exe tests/test_rc_trace.py
"""
import json
import os
import sys
import tempfile
from pathlib import Path

APP = os.path.join(os.path.dirname(__file__), "..", "app")
sys.path.insert(0, APP)

import rc_trace  # noqa: E402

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
    print("== T1 指纹稳定、区分内容、不泄漏正文 ==")
    fp1 = rc_trace.fingerprint("SECRET_TEXT_HERE")
    fp2 = rc_trace.fingerprint("SECRET_TEXT_HERE")
    fp3 = rc_trace.fingerprint("OTHER_TEXT")
    check("同内容同指纹", fp1 == fp2)
    check("不同内容不同指纹", fp1 != fp3)
    check("指纹不含正文", "SECRET" not in fp1 and len(fp1) == 16)

    print("== T2 请求快照只记 assistant ==")
    rows = rc_trace.request_view([
        {"role": "user", "content": "u"},
        {"role": "assistant", "content": "a", "reasoning_content": "think"},
        {"role": "assistant", "content": "b"},
        {"role": "tool", "content": "t"},
    ])
    check("只收 2 条 assistant", len(rows) == 2, rows)
    check("带 rc 记长度", rows[0]["rc"] == 5, rows[0])
    check("缺 rc 记 None", rows[1]["rc"] is None, rows[1])

    print("== T3 响应快照 ==")
    v = rc_trace.response_view({
        "role": "assistant", "content": "a", "reasoning_content": "think"})
    check("响应 rc 长度", v["rc_len"] == 5, v)
    check("响应指纹与请求一致", v["fp"] == rows[0]["fp"])

    print("== T4 配对：发出带 rc、发回丢 rc 能抓出 ==")
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "trace.jsonl"
        rc_trace.record(p, {"phase": "out", "fp": fp1, "rc_len": 110,
                            "resolved": "deepseek-flash@deepseek-api"})
        rc_trace.record(p, {"phase": "out", "fp": fp3, "rc_len": 0})
        incoming = [
            {"fp": fp1, "rc": None},  # 同一条，发回时 rc 没了 → 命中
            {"fp": fp3, "rc": None},  # 发送时就没 rc → 不算
        ]
        lost = rc_trace.analyze(p, incoming)
        check("抓出 1 条丢失", len(lost) == 1, lost)
        check("丢失指纹正确", lost and lost[0]["fp"] == fp1, lost)
        check("带出发送时长度", lost and lost[0]["sent_rc_len"] == 110, lost)
        raw = p.read_text(encoding="utf-8")
        check("日志不记正文", "SECRET" not in raw)

    print("== T5 全都没丢时不误报 ==")
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "trace.jsonl"
        rc_trace.record(p, {"phase": "out", "fp": fp1, "rc_len": 110})
        lost = rc_trace.analyze(p, [{"fp": fp1, "rc": 110}])
        check("无误报", lost == [], lost)

    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
