"""
配置热重载不丢当次计数（纯内存回归测试）

覆盖：
  H1 adapter 调用统计（成功/失败/token/延迟/最近错误）热重载后保留
  H2 熔断器运行时状态（fails/open_until/state）热重载后保留
  H3 会话亲和钉住值热重载后保留
  H4 被删除/停用的通道状态不迁移；新增通道从零开始
  H5 不调用 carry_over（模拟冷启动/直接新建）确实从零开始 —— 反向对照
  H6 阈值/冷却随新配置，不被旧值覆盖（只搬运行时计数字段）

运行：C:/Python314/python.exe tests/test_hot_reload_carry.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from base import Adapter  # noqa: E402
from pool import ChannelPool  # noqa: E402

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


class MemAdapter(Adapter):
    kind = "official"

    def __init__(self, cid, priority=1, enabled=True):
        super().__init__(cid, "mem-" + cid, priority)
        self.enabled = enabled
        self.models = ["m1"]

    def supports_model(self, model):
        return model in self.models

    def list_models(self):
        return [{"id": m, "owned_by": self.cid} for m in self.models]

    def health(self):
        return {"ok": True, "detail": "mem"}

    def chat(self, body, stream):
        return {}, body.get("model"), {}


def make_pool(specs, cooldown=300, fail_threshold=3):
    adapters = [MemAdapter(cid, priority=i + 1, enabled=en)
                for i, (cid, en) in enumerate(specs)]
    return ChannelPool(adapters, cooldown=cooldown, fail_threshold=fail_threshold)


# --- H1/H2/H3: 填充旧池运行时状态，迁移到新池 ---
old = make_pool([("a", True), ("b", True)])
a_old = old.by_id("a")
a_old.record(True, latency=2.0, prompt_tokens=120, completion_tokens=30)
a_old.record(False, error="上游 500", latency=1.0, prompt_tokens=10, completion_tokens=0)
b_old = old.by_id("b")
b_old.record(True, latency=0.5, prompt_tokens=7, completion_tokens=2)
# 熔断：a 连续失败到阈值
br_a = old._breakers["a"]
for _ in range(3):
    br_a.record_failure()
open_until = br_a.open_until
# 会话亲和
old._affinity.pin("sess-1", "a")

new = make_pool([("a", True), ("b", True)], cooldown=600, fail_threshold=5)
migrated = new.carry_over(old)

st_a = new.by_id("a").stats()
check("H1 成功/失败计数保留", st_a["ok"] == 1 and st_a["fail"] == 1, st_a)
check("H1 token 保留", st_a["prompt_tokens"] == 130 and st_a["completion_tokens"] == 30, st_a)
check("H1 延迟与最近错误保留",
      abs(st_a["total_latency"] - 3.0) < 1e-6 and st_a["last_error"] == "上游 500", st_a)
st_b = new.by_id("b").stats()
check("H1 另一通道统计也迁移", st_b["ok"] == 1 and st_b["prompt_tokens"] == 7, st_b)

br_new = new._breakers["a"]
check("H2 熔断状态保留",
      br_new.state == br_a.state and br_new.fails == br_a.fails
      and br_new.open_until == open_until,
      (br_new.snapshot(), br_a.snapshot()))
check("H3 会话亲和保留", new._affinity.get("sess-1") == "a", new._affinity.snapshot())

# --- H6: 阈值随新配置，旧运行时字段不被阈值覆盖 ---
check("H6 熔断阈值取新配置", br_new.fail_threshold == 5 and br_new.cooldown == 600,
      (br_new.fail_threshold, br_new.cooldown))

# --- H4: 删除/停用通道不迁，新增通道从零 ---
old2 = make_pool([("gone", True), ("off", True), ("keep", True)])
for cid in ("gone", "off", "keep"):
    old2.by_id(cid).record(True, prompt_tokens=11, completion_tokens=1)
old2._affinity.pin("sess-2", "gone")
old2._affinity.pin("sess-3", "keep")

new2 = make_pool([("off", False), ("keep", True), ("fresh", True)])
migrated2 = new2.carry_over(old2)
check("H4 删除通道不迁", set(migrated2) == {"keep"}, migrated2)
check("H4 停用通道统计为零", new2.by_id("off").stats()["prompt_tokens"] == 0)
check("H4 保留通道统计迁移", new2.by_id("keep").stats()["prompt_tokens"] == 11)
check("H4 新增通道从零", new2.by_id("fresh").stats()["ok"] == 0)
check("H4 已删通道的亲和不残留", new2._affinity.get("sess-2") is None)
check("H4 保留通道的亲和迁回", new2._affinity.get("sess-3") == "keep")

# --- H4b: auto-router 的 (model, cid) 元组形态亲和 ---
old3 = make_pool([("a", True), ("b", True)])
old3._affinity.pin("auto|ip", ("m1", "a"))   # auto-router 钉住值
old3._affinity.pin("auto|dead", ("m1", "gone"))
new3 = make_pool([("a", True), ("b", True)])
new3.carry_over(old3)
check("H4b 元组形态亲和迁移", new3._affinity.get("auto|ip") == ("m1", "a"),
      new3._affinity.snapshot())
check("H4b 元组形态已删通道不迁", new3._affinity.get("auto|dead") is None)

# --- H5: 反向对照：不迁移就是零 ---
cold = make_pool([("a", True)])
check("H5 冷启动统计从零", cold.by_id("a").stats()["ok"] == 0)
check("H5 冷启动熔断闭合", cold._breakers["a"].snapshot()["state"] == "closed")

print("\nTOTAL %d PASS %d FAIL %d" % (PASS + FAIL, PASS, FAIL))
sys.exit(1 if FAIL else 0)
