"""
同通道瞬态超时快速失败回归测试

背景：2026-12-14 auto-router 的 chain 里同一个 zhanlu 通道挂了多个模型候选
（glm-5.3 / v4.1-flash / glm-5.3-flash）。瞬态超时 should_switch=True，
于是换成下一个模型在同一个卡死的 zl.exe serve 上再等 90s，三个模型串行
合计 270s，Trae 客户端早已 Connection timeout。

修复：瞬态超时（no_breaker）的通道记入 transient_failed，同通道其余模型
候选直接跳过（不等待），但仍正常保留跨通道降级。

覆盖：
  R1 routes.py 初始化 transient_failed 集合
  R2 no_breaker 错误把 cid 记入 transient_failed
  R3 循环开头对同通道候选做 transient_skip，且带诊断 trace
  R4 跳过判据只按 cid，不影响其它通道（跨通道仍可降级）

运行：C:/Python314/python.exe tests/test_retry_skip.py
"""
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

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


def main():
    src = open(os.path.join(ROOT, "app", "routes.py"), encoding="utf-8").read()

    # R1 初始化
    check("R1 初始化 transient_failed 集合",
          "transient_failed = set()" in src)

    # R2 no_breaker 时记入
    r2 = ("if getattr(exc, \"no_breaker\", False):" in src
          and "transient_failed.add(cid)" in src)
    check("R2 瞬态超时记入通道", r2)

    # R3 同通道跳过 + trace
    r3 = ("if cid in transient_failed:" in src
          and "\"transient_skip\"" in src)
    check("R3 同通道候选跳过并记 trace", r3)

    # R4 判据只按 cid：跳过分支里没有 break（否则会连累后面的其它通道）
    skip_block = src[src.index("if cid in transient_failed:"):
                     src.index("# 人工指定通道")]
    check("R4 跳过分支不 break（保留跨通道降级）",
          "break" not in skip_block, skip_block[:200])
    check("R4 跳过时 append cid 保持 attempted 完整",
          "attempted.append(cid)" in skip_block)

    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
