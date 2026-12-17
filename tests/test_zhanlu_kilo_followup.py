"""
Zhanlu 续接指令卡死规避回归测试

背景：2026-12-14 实测 Kilo/zl serve 在新建空 session 里遇到孤立的续接指令
（"继续"/"重试"/"continue" 等）会陷入等待循环、永不返回直到超时。Trae 的
「继续 / 重试」按钮正是发这类短指令。修复：_messages_to_parts 检测到
「续接词 + 无实质任务内容」的末条 user 消息时，补一段说明前缀，明确上下文
已在消息内，避免 Kilo 去找不存在的历史会话。

覆盖：
  F1 已知会卡死的续接空指令都被标记
  F2 带具体任务的正常请求不被误伤
  F3 多轮消息只看末条；assistant 末条不标记
  F4 system 合并后仍能识别续接末条

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_followup.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app", "adapters"))

import zhanlu_kilo as zmod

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


def marked(msgs):
    parts = zmod.ZhanluKiloAdapter._messages_to_parts(msgs)
    return "请求说明" in "".join(p["text"] for p in parts)


def main():
    followups = ["继续", "继续任务", "重试", "continue", "retry", "请继续执行",
                 "请重新执行一次", "请接着做上一次的任务", "重新执行", "再次执行",
                 "继续吧", "重试一下", "继续。", "continue..."]
    normal = ["只回复OK", "1+1等于几？", "重新写一封邮件给张三",
              "继续下面的翻译：hello world", "重试支付接口并报告错误码",
              "继续完成这个函数：def foo():", "请重新计算一下上个月的报表",
              "接下来我们讨论价格", "持续集成怎么做"]

    print("=== F1 续接空指令应被标记 ===")
    for t in followups:
        check("标记 %r" % t, marked([{"role": "user", "content": t}]))

    print("=== F2 正常请求不应误伤 ===")
    for t in normal:
        check("放行 %r" % t, not marked([{"role": "user", "content": t}]))

    print("=== F3 多轮只看末条 ===")
    check("末条续接→标记",
          marked([{"role": "user", "content": "记住12345"},
                  {"role": "assistant", "content": "好的"},
                  {"role": "user", "content": "继续"}]))
    check("末条正常→不标记",
          not marked([{"role": "user", "content": "继续"},
                      {"role": "assistant", "content": "好的"},
                      {"role": "user", "content": "数字是多少"}]))
    check("assistant 末条不标记",
          not marked([{"role": "user", "content": "继续"},
                      {"role": "assistant", "content": "继续"}]))

    print("=== F4 system 合并后仍能识别 ===")
    check("system+续接→标记",
          marked([{"role": "system", "content": "You are helpful."},
                  {"role": "user", "content": "重试"}]))

    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
