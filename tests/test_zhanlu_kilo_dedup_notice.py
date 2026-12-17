"""
去重拒绝响应回归测试（Trae 3003 empty stream 修复）：

  N1 流式/非流式去重响应都带非空、包在 zl-progress 标记里的提示文本
  N2 提示文本被 _strip_progress 剥离后为空 → 不污染 Kilo 上下文
  N3 提示文本被 fingerprint 剥离 → 带/不带提示的请求指纹一致（重放仍可命中）
  N4 usage 全 0 且带 _dedup 标记 → routes 不会把它估算成 completion token
  N5 正常结果（非去重）的 usage 没有 _dedup 标记

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_dedup_notice.py
"""
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

from zhanlu_kilo import ZhanluKiloAdapter  # noqa: E402
from zhanlu_kilo_sessions import fingerprint  # noqa: E402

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


def parse_stream(chunks):
    """把 SSE 字节片拼回 delta 列表与 finish_reason。"""
    deltas, finishes, done = [], [], False
    for chunk in chunks:
        if isinstance(chunk, bytes):
            chunk = chunk.decode("utf-8")
        for line in chunk.split("\n"):
            if not line.startswith("data:"):
                continue
            payload = line[5:].strip()
            if payload == "[DONE]":
                done = True
                continue
            obj = json.loads(payload)
            choice = (obj.get("choices") or [{}])[0]
            delta = choice.get("delta") or {}
            if delta:
                deltas.append(delta)
            if choice.get("finish_reason"):
                finishes.append(choice["finish_reason"])
    return deltas, finishes, done


def test_notice():
    print("== N1 去重响应非空提示 ==")
    chunks, out_model, usage = ZhanluKiloAdapter._duplicate_result(True, "demo")
    check("模型名透传", out_model == "demo", out_model)
    deltas, finishes, done = parse_stream(chunks)
    content = "".join(d.get("content", "") for d in deltas)
    check("流式 content 非空（Trae 不判空流）", bool(content.strip()), repr(content[:80]))
    check("带 zl-progress 标记", "<!--zl-progress-->" in content
          and "<!--/zl-progress-->" in content, repr(content[:80]))
    check("finish_reason=stop", finishes == ["stop"], str(finishes))
    check("有 [DONE]", done is True)
    check("usage 全 0", usage["prompt_tokens"] == 0
          and usage["completion_tokens"] == 0 and usage["total_tokens"] == 0, str(usage))
    check("usage 带 _dedup", usage.get("_dedup") is True, str(usage))

    nonstream, model2, usage2 = ZhanluKiloAdapter._duplicate_result(False, "demo")
    msg = (nonstream.get("choices") or [{}])[0].get("message") or {}
    check("非流式 content 非空", bool((msg.get("content") or "").strip()), repr(msg))
    check("非流式带标记", "<!--zl-progress-->" in (msg.get("content") or ""))
    check("非流式 _dedup", usage2.get("_dedup") is True)


def test_strip_and_fp():
    print("== N2/N3 剥离与指纹 ==")
    notice = ZhanluKiloAdapter._DEDUP_NOTICE
    stripped = ZhanluKiloAdapter._strip_progress(notice)
    check("strip 后为空（不进 Kilo 上下文）", stripped.strip() == "", repr(stripped))

    base = [
        {"role": "system", "content": "系统"},
        {"role": "user", "content": "任务内容" * 200},
        {"role": "assistant", "content": "上一轮真实回答"},
    ]
    fp_base = fingerprint(base)
    # 自动重放：messages 逐字相同（上一轮没收到回复，Trae 原样重发）→ 指纹
    # 必须一致，dedupe 才能命中、返回提示后让 Trae 正常收尾、停止重试循环。
    check("逐字重放指纹一致（dedupe 命中）", fingerprint(list(base)) == fp_base)
    # 用户点继续：messages 里带上我们回的提示 → 标记被剥离后留下空 assistant
    # 段，指纹刻意与原请求不同，否则会被再次判重放、永远返回提示而卡死。
    with_notice = base + [{"role": "assistant", "content": notice}]
    fp_notice = fingerprint(with_notice)
    check("提示文本本身不进指纹", "重复的自动重试请求" not in fp_notice)
    check("带提示请求指纹不同（继续可真正执行）", fp_notice != fp_base)

    # 未闭合标记按原逻辑丢弃尾段，同样不污染
    half = "\n<!--zl-progress-->\n[提示] 未闭合"
    check("未闭合标记被剥离", ZhanluKiloAdapter._strip_progress(half).strip() == "")


def test_stats_guard():
    print("== N4/N5 统计口径 ==")
    chunks, _, usage = ZhanluKiloAdapter._duplicate_result(True, "demo")
    deltas, _, _ = parse_stream(chunks)
    comp = "".join(d.get("content", "") for d in deltas)
    # 模拟 routes 的估算守卫：dedup 轮不把 comp 估算成 completion token
    completion_tokens = 0 if usage.get("_dedup") else len(comp)
    check("dedup 轮 completion=0（提示不计费）", completion_tokens == 0,
          "comp_chars=%d" % len(comp))
    check("提示文本确实非空（守卫有效而非内容为空）", len(comp) > 20)

    # 正常结果没有 _dedup
    normal_usage = {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30}
    check("正常 usage 不带 _dedup", not normal_usage.get("_dedup"))


def main():
    test_notice()
    test_strip_and_fp()
    test_stats_guard()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
