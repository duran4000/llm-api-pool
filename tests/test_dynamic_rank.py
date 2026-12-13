"""
动态选路排序回归（纯内存）
覆盖：
  D1 配置归一化（阈值顺序/边界/坏值）
  D2 四层字典序：硬门槛沉底 > 模态匹配 > 健康度档 > 速度档 > 手工序
  D3 20% 滞回：领先不足阈值不换位
  D4 观察档轮转 / 滞回保档
  D5 DynamicRanker 冷却与安静时段冻结
  D6 与 auto_router 集成：动态策略改变选路，且不写配置顺序
  D7 滑动窗口样本：只统计窗口内、重置清空

运行：C:/Python314/python.exe tests/test_dynamic_rank.py
"""
import os
import sys
import time
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

_fake_app = types.ModuleType("app")
_fake_app.API_KEYS = set()
_fake_app.REQUIRE_KEY = False
sys.modules.setdefault("app", _fake_app)

from dynamic_rank import (DEFAULT_CONFIG, DynamicRanker, build_entry,  # noqa: E402
                          entry_key, is_preferred, normalize_config,
                          preferred_pairs_first, rank_entries)
from config_editor import validate_config  # noqa: E402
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


def ent(model, cid, i, health=None, latency=None, state="ok",
        caps=("text",), needed=(), usable=True, data_uri=False, data_uri_ok=True):
    return {"model": model, "cid": cid, "index": i, "health": health,
            "latency": latency, "state": state, "caps": set(caps),
            "needed": set(needed), "usable": usable, "data_uri": data_uri,
            "data_uri_ok": data_uri_ok}


def ids(rows):
    return [e["model"] for e in rows]


class MemAdapter(Adapter):
    def __init__(self, cid, priority=1):
        super().__init__(cid, "mem-" + cid, priority)
        self.models = []

    def supports_model(self, model):
        return model in self.models

    def list_models(self):
        return [{"id": m} for m in self.models]

    def chat(self, body, stream=False):
        return {}, body.get("model"), {"prompt_tokens": 1, "completion_tokens": 1}


class FakeMH:
    def __init__(self, rows):
        self.rows = rows

    def state_for(self, model, cid):
        return self.rows.get((model, cid), {"state": "unverified"})

    def window_stats(self, model, cid, window=1800):
        r = self.rows.get((model, cid), {})
        return {"rate": r.get("rate"), "latency": r.get("latency")}


def test_config():
    cfg = normalize_config(None)
    check("默认关闭/30分钟窗口", cfg["enabled"] is False
          and cfg["window_minutes"] == 30, cfg)
    bad = normalize_config({"health_low": 99, "health_high": 95,
                            "window_minutes": -1, "lead_ratio": 9})
    check("低档高于高档时自动拉开", bad["health_low"] < bad["health_high"], bad)
    check("数值边界收敛", bad["window_minutes"] == 1 and bad["lead_ratio"] == 2.0, bad)
    check("字符串开关可解析", normalize_config({"enabled": "yes"})["enabled"] is True)


def test_layers():
    cfg = normalize_config({"health_high": 95, "health_low": 70, "lead_ratio": 0.2})
    rows = [
        ent("m-fail", "a", 0, health=100, latency=0.1, state="failing"),
        ent("m-high", "a", 1, health=99, latency=0.2),
        ent("m-mid", "a", 2, health=80, latency=0.2),
        ent("m-low", "a", 3, health=60, latency=0.2),
        ent("m-obs", "a", 4),
    ]
    ordered, info = rank_entries(rows, cfg)
    check("硬门槛沉底", ids(ordered)[-1] == "m-fail", ids(ordered))
    rest = [x for x in ids(ordered) if x != "m-fail"]
    check("健康度三档 + 观察档顺序",
          rest == ["m-high", "m-mid", "m-low", "m-obs"], rest)

    imgs = [
        ent("m-nomatch", "a", 0, health=100, latency=0.1, caps=("text",)),
        ent("m-match", "a", 1, health=60, latency=3.0, caps=("text", "image")),
    ]
    check("模态匹配优先于健康度",
          ids(rank_entries([dict(r, needed={"image"}) for r in imgs], cfg)[0])
          == ["m-match", "m-nomatch"])
    check("无模态请求不挑能力",
          ids(rank_entries(imgs, cfg)[0]) == ["m-nomatch", "m-match"])


def test_speed_hysteresis():
    cfg = normalize_config({"health_high": 95, "health_low": 70, "lead_ratio": 0.2})
    # 手工序把慢的放前面：差距 10% < 20% 时不换位。
    rows = [ent("m-slow", "a", 0, health=99, latency=1.1),
            ent("m-fast", "a", 1, health=99, latency=1.0)]
    ordered, info = rank_entries(rows, cfg)
    check("20%内同档保持手工顺序", ids(ordered) == ["m-slow", "m-fast"], ids(ordered))
    rows2 = [ent("m-slow", "a", 0, health=99, latency=1.5),
             ent("m-fast", "a", 1, health=99, latency=1.0)]
    check("明显更快才换位", ids(rank_entries(rows2, cfg)[0]) == ["m-fast", "m-slow"])


def test_observation_rotation():
    cfg = normalize_config({"observation_every": 2})
    rows = [ent("m-a", "a", 0, health=99, latency=0.2),
            ent("m-o1", "a", 1), ent("m-o2", "a", 2), ent("m-o3", "a", 3)]
    r0 = ids(rank_entries(rows, cfg, rotation=0)[0])
    r1 = ids(rank_entries(rows, cfg, rotation=1)[0])
    r2 = ids(rank_entries(rows, cfg, rotation=2)[0])
    r3 = ids(rank_entries(rows, cfg, rotation=3)[0])
    check("观察档轮流获得机会", r0[1:] != r1[1:] and r1[1:] != r2[1:]
          and r0[1:] == r3[1:], (r0, r1, r2, r3))
    check("轮转不影响已验证档", r0[0] == r1[0] == r2[0] == "m-a")


def test_ranker_state():
    cfg = {"enabled": True, "rebalance_cooldown": 300, "observation_every": 2}
    holder = {"config": {"dynamic_sort": cfg}, "quiet": False}
    r = DynamicRanker(cfg, get_config=lambda: holder["config"],
                      is_quiet=lambda: holder["quiet"])
    slow = ent("m-slow", "a", 0, health=99, latency=2.0)
    fast = ent("m-fast", "a", 1, health=99, latency=0.2)
    first, _ = r.rank([slow, fast], now=1000)
    check("首次按速度重排", ids(first) == ["m-fast", "m-slow"], ids(first))
    fast["latency"] = 9.0
    second, info = r.rank([slow, fast], now=1010)
    check("冷却期内沿用上轮顺序", ids(second) == ["m-fast", "m-slow"]
          and info["dynamic"]["frozen"] == "cooldown", (ids(second), info))
    third, info = r.rank([slow, fast], now=1400)
    check("冷却结束后重排", ids(third) == ["m-slow", "m-fast"]
          and info["dynamic"]["frozen"] == "", (ids(third), info))
    holder["quiet"] = True
    fast["latency"] = 0.1
    fourth, info = r.rank([slow, fast], now=2000)
    check("安静时段冻结排序", ids(fourth) == ids(third)
          and info["dynamic"]["frozen"] == "quiet", (ids(fourth), info))
    r.reset()
    check("重置清空冷却状态", not r.describe()["scopes"])


def test_auto_router_integration():
    a1 = MemAdapter("a", 1); a1.models = ["m1", "m2"]
    a2 = MemAdapter("b", 2); a2.models = ["m1", "m2"]
    a1.models = ["m1"]; a2.models = ["m2"]
    mh = FakeMH({("m1", "a"): {"state": "ok", "rate": 0.5, "latency": 2.0},
                 ("m2", "b"): {"state": "ok", "rate": 1.0, "latency": 0.2}})
    holder = {"config": {"dynamic_sort": {"enabled": False}}}
    ranker = DynamicRanker(get_config=lambda: holder["config"])
    pool = ChannelPool([a1, a2], model_pool=[
        {"id": "m1", "providers": ["a"], "capabilities": ["text"]},
        {"id": "m2", "providers": ["b"], "capabilities": ["text"]},
    ], model_health=mh, auto_router_config={"enabled": True, "strategy": "priority"},
        dynamic_ranker=ranker)
    base = pool.auto_router.build_chain(body={"model": "auto-router", "messages": []})
    check("关闭动态按手工顺序", base["chain_models"] == ["m1", "m2"], base)

    pool.auto_router.strategy = "dynamic"
    dyn = pool.auto_router.build_chain(body={"model": "auto-router", "messages": []})
    check("dynamic策略改变真实选路", dyn["chain_models"] == ["m2", "m1"], dyn)
    check("配置顺序不被改写", list(pool.model_pool.keys()) == ["m1", "m2"])
    check("选路记录带动态信息", dyn["routing"].get("dynamic", {}).get("enabled") is True,
          dyn.get("routing"))

    holder["config"]["dynamic_sort"]["enabled"] = True
    pool.auto_router.strategy = "priority"
    auto = pool.auto_router.build_chain(body={"model": "auto-router", "messages": []})
    check("全局开关也接管选路", auto["chain_models"] == ["m2", "m1"], auto)


def test_window_samples():
    a = MemAdapter("a", 1)
    mh_rows = {}
    mh = type("MH", (), {
        "state_for": lambda self, m, c: {"state": "ok"},
        "window_stats": lambda self, m, c, window=1800: mh_rows[(m, c)],
        "reset_all": lambda self: None,
    })()
    pool = ChannelPool([a], model_pool=[{"id": "m1", "providers": ["a"]}],
                       model_health=mh, auto_router_config={"enabled": False})
    from model_health import ModelHealth
    real = ModelHealth({})
    real.record_call("m1", "a", True, latency=0.2)
    real.record_call("m1", "a", False, latency=2.0, error="x")
    w = real.window_stats("m1", "a", 1800)
    check("窗口统计成功/失败", (w["ok"], w["total"], w["rate"]) == (1, 2, 0.5), w)
    check("窗口耗时取均值", w["latency"] == 1.1, w)
    stale = ModelHealth({})
    stale.record_call("m1", "a", True, latency=0.2)
    stale._samples[("m1", "a")][0] = (time.time() - 7200, True, 0.2)
    check("超窗样本被排除", stale.window_stats("m1", "a", 1800)["total"] == 0)
    stale.reset_all()
    check("重置清空样本", not stale._samples)

    cfg, errors, _ = validate_config({"channels": [], "dynamic_sort": {"enabled": True}})
    check("配置校验保留动态段", not errors and cfg["dynamic_sort"]["enabled"] is True, errors)


def test_preferred():
    """买了套餐要优先用完的模型：过硬门槛和模态就置顶，健康度/速度不再比。"""
    cfg = normalize_config({"preferred_models": "MiniMax-M3@minimax, m-any"})
    check("优先名单归一化（去重/逗号串）",
          cfg["preferred_models"] == ["MiniMax-M3@minimax", "m-any"], cfg)
    check("模型@供应商只认那一对",
          is_preferred("MiniMax-M3", "minimax", cfg)
          and not is_preferred("MiniMax-M3", "other", cfg), cfg)
    check("只写模型名则覆盖所有供应商", is_preferred("m-any", "x", cfg), cfg)

    pc = normalize_config({"preferred_models": ["MiniMax-M3@minimax"],
                           "health_high": 95, "health_low": 70, "lead_ratio": 0.2})
    rows = [
        ent("m-fast", "a", 0, health=100, latency=0.671),
        ent("MiniMax-M3", "minimax", 1, health=80, latency=2.613),
    ]
    ordered, info = rank_entries(rows, pc)
    check("优先模型压过健康度与速度", ids(ordered)[0] == "MiniMax-M3", ids(ordered))
    check("落选原因写明非优先模型",
          "m-fast@a：非优先模型（优先：MiniMax-M3@minimax）"
          in "\n".join(info["losses"]), info["losses"])

    # 两个都在名单里：第 1 优先必须压过第 2 优先，不能被健康度翻盘。
    # 这正是 2026-12-13「M3 排第一却选中 dsv」的场景。
    pc2 = normalize_config({"preferred_models": [
        "MiniMax-M3@minimax", "dsv4.1-flash@mobilework"],
        "health_high": 95, "health_low": 70, "lead_ratio": 0.2})
    rows2 = [
        ent("dsv4.1-flash", "mobilework", 0, health=100, latency=0.6),
        ent("MiniMax-M3", "minimax", 1, health=91.4, latency=2.6),
    ]
    ordered2, info2 = rank_entries(rows2, pc2)
    check("名单内第1优先压过第2（不被健康度翻盘）",
          ids(ordered2) == ["MiniMax-M3", "dsv4.1-flash"], ids(ordered2))
    check("落选原因写明优先位次而非笼统非优先",
          "dsv4.1-flash@mobilework：优先位次靠后（第2 vs 第1）"
          in "\n".join(info2["losses"]), info2["losses"])
    # 反转名单顺序，第 1 优先跟着换人，证明靠的是位次不是模型名。
    pc3 = normalize_config({"preferred_models": [
        "dsv4.1-flash@mobilework", "MiniMax-M3@minimax"],
        "health_high": 95, "health_low": 70})
    check("反转名单则首选跟着换",
          ids(rank_entries(rows2, pc3)[0]) == ["dsv4.1-flash", "MiniMax-M3"],
          ids(rank_entries(rows2, pc3)[0]))

    sick = [dict(rows[1], state="probe_failed"), rows[0]]
    check("优先模型探测失败仍沉底",
          ids(rank_entries(sick, pc)[0]) == ["m-fast", "MiniMax-M3"], sick)
    nomatch = [dict(rows[1], needed={"image"}, caps=("text",)), rows[0]]
    check("优先模型模态不匹配仍沉底",
          ids(rank_entries(nomatch, pc)[0]) == ["m-fast", "MiniMax-M3"], nomatch)

    # 非动态路径：稳定提前，且残余候选保持原顺序
    class P:
        def __init__(self, cid):
            self.cid = cid

    a1, a2, a3 = P("minimax"), P("a"), P("b")
    pairs = preferred_pairs_first(
        [("m-fast", a2), ("MiniMax-M3", a1), ("m-other", a3)], pc)
    check("关闭动态时优先对也提前",
          [m for m, _ in pairs] == ["MiniMax-M3", "m-fast", "m-other"], pairs)

    # 名单变更要立刻冲破冷却；否则改了首选还要等 300 秒。
    holder = {"config": {"dynamic_sort": dict(pc, enabled=True)}}
    r = DynamicRanker(pc, get_config=lambda: holder["config"])
    r.rank(rows, now=1000)
    holder["config"] = {"dynamic_sort": dict(
        pc, enabled=True, preferred_models=["m-fast@a"])}
    after, _ = r.rank(rows, now=1010)
    check("改优先名单立即重排，不吃冷却", ids(after)[0] == "m-fast", ids(after))


def test_loss_explain():
    """落选原因要定位到决定性的一层，不能让「有图形能力却没被选中」变成黑盒。"""
    cfg = normalize_config({"health_high": 95, "health_low": 70, "lead_ratio": 0.2})
    rows = [
        ent("m-fast", "a", 0, health=100, latency=0.671),
        ent("m-slow", "b", 1, health=100, latency=2.613),
        ent("m-sick", "c", 2, health=100, latency=5.0, state="probe_failed"),
        ent("m-low", "d", 3, health=60, latency=3.0),
    ]
    ordered, info = rank_entries(rows, cfg)
    losses = "\n".join(info.get("losses") or [])
    check("快者中选", ids(ordered)[0] == "m-fast", ids(ordered))
    check("速度档落选写明耗时对比",
          "m-slow@b：速度档落后（2.613s vs 最快 0.671s）" in losses, losses)
    check("硬门槛落选写明探测失败",
          "m-sick@c：硬门槛沉底（极小探测失败）" in losses, losses)
    check("健康度落选写明百分比",
          "m-low@d：健康度档落后（60.0% vs 100.0%）" in losses, losses)

    imgs = [
        ent("m-match", "a", 0, health=60, latency=3.0, caps=("text", "image")),
        ent("m-nomatch", "b", 1, health=100, latency=0.2, caps=("text",)),
    ]
    _, img_info = rank_entries([dict(r, needed={"image"}) for r in imgs], cfg)
    check("模态落选写明缺图形",
          "m-nomatch@b：模态不匹配（缺图形）" in "\n".join(img_info["losses"]),
          img_info["losses"])

    # 冷却冻结时沿用上轮落选原因，不能因为不重算就丢失解释
    ranker = DynamicRanker(dict(cfg, enabled=True),
                           get_config=lambda: {"dynamic_sort": dict(cfg, enabled=True)})
    ranker.rank(rows, now=1000)
    _, frozen = ranker.rank(rows, now=1010)
    check("冻结时保留落选原因",
          any("速度档落后" in x for x in frozen["dynamic"]["losses"]),
          frozen["dynamic"])


def main():
    print("=== 动态选路排序 ===")
    test_config()
    test_layers()
    test_speed_hysteresis()
    test_observation_rotation()
    test_ranker_state()
    test_auto_router_integration()
    test_window_samples()
    test_preferred()
    test_loss_explain()
    print("\n最终 %d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
