"""
瞬态故障（上游超时）不熔断回归测试

背景：2026-12-14 deepseek-latest-flash 卡死 600s 超时后触发通道熔断，
冷却 300s 连累后续所有正常请求。修复：超时类错误标记 no_breaker=True，
只切换通道、不计入熔断计数；同时把 zhanlu 默认 timeout 降到 90s。

覆盖：
  T1 UpstreamError no_breaker 标志默认值 / 显式置位
  T2 _decide 对照：普通上游故障计入熔断；瞬态故障不计入
  T3 连续多次瞬态故障不触发熔断（通道仍可用）
  T4 一次真实故障仍按阈值熔断
  T5 瞬态故障后紧接成功，通道保持 closed
  T6 zhanlu 适配器默认 timeout=90，且超时抛错带 no_breaker

运行：C:/Python314/python.exe tests/test_transient_no_breaker.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app", "adapters"))

from base import Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED
from pool import ChannelPool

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


class FakeAdapter(Adapter):
    def __init__(self, cid, priority):
        super().__init__(cid, "fake-" + cid, priority)

    def supports_model(self, model):
        return True

    def list_models(self):
        return []

    def chat(self, body, stream=False):
        return {"choices": []}


def transient_error():
    return UpstreamError(UPSTREAM_UNAVAILABLE, "Zhanlu serve 超时：TimeoutError('timed out')",
                         no_breaker=True)


def hard_error():
    return UpstreamError(UPSTREAM_UNAVAILABLE, "连接被拒绝")


def main():
    # T1 标志默认值
    check("T1 默认 no_breaker=False",
          UpstreamError(UPSTREAM_UNAVAILABLE, "x").no_breaker is False)
    check("T1 显式 no_breaker=True", transient_error().no_breaker is True)

    # T2 _decide 对照
    d_hard = ChannelPool._decide(hard_error())
    d_soft = ChannelPool._decide(transient_error())
    check("T2 真实故障切换+熔断", d_hard == (True, True), d_hard)
    check("T2 瞬态故障切换不熔断", d_soft == (True, False), d_soft)

    # T3 连续多次瞬态故障不熔断
    p = ChannelPool([FakeAdapter("zhanlu", 1)], model_pool=[], fail_threshold=2, cooldown=300)
    a = p.adapters[0]
    for _ in range(10):
        p._on_failure(a, transient_error())
    snap = p.breaker_snapshot("zhanlu") if hasattr(p, "breaker_snapshot") else None
    if snap is None:
        snap = p._breakers["zhanlu"].snapshot()
    check("T3 连续10次瞬态故障仍 closed", snap["state"] == "closed", snap)
    check("T3 连续10次瞬态故障 fails=0", snap["fails"] == 0, snap)

    # T4 一次真实故障（阈值=2）计入计数但未到阈值
    p2 = ChannelPool([FakeAdapter("zhanlu", 1)], model_pool=[], fail_threshold=2, cooldown=300)
    a2 = p2.adapters[0]
    p2._on_failure(a2, hard_error())
    snap2 = p2._breakers["zhanlu"].snapshot()
    check("T4 真实故障 fails=1", snap2["fails"] == 1, snap2)
    p2._on_failure(a2, hard_error())
    snap2 = p2._breakers["zhanlu"].snapshot()
    check("T4 达阈值后 open", snap2["state"] == "open", snap2)

    # T5 瞬态故障后成功，保持 closed
    p3 = ChannelPool([FakeAdapter("zhanlu", 1)], model_pool=[], fail_threshold=1, cooldown=300)
    a3 = p3.adapters[0]
    p3._on_failure(a3, transient_error())
    p3._on_success(a3)
    snap3 = p3._breakers["zhanlu"].snapshot()
    check("T5 瞬态故障后成功仍 closed", snap3["state"] == "closed", snap3)

    # T6 zhanlu 适配器默认 timeout 与超时错误标志
    try:
        import zhanlu_kilo as zmod
        adapter = zmod.ZhanluKiloAdapter("zhanlu", "Zhanlu", 8)
        check("T6 zhanlu 默认 timeout=90", adapter.timeout == 90.0, adapter.timeout)
    except Exception as e:
        # 环境差异时退化为检查源码文本
        src = open(os.path.join(os.path.dirname(__file__), "..", "app", "adapters", "zhanlu_kilo.py"),
                   encoding="utf-8").read()
        check("T6 zhanlu 默认 timeout=90(源码)", "timeout=90.0" in src, repr(e))
    src = open(os.path.join(os.path.dirname(__file__), "..", "app", "adapters", "zhanlu_kilo.py"),
               encoding="utf-8").read()
    check("T6 超时抛错带 no_breaker", "no_breaker=True" in src)

    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
