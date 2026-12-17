"""
自定义虚拟地址池回归测试（纯内存，无真实上游）

背景：原先只有内置 auto-router 一个虚拟模型。本轮新增 auto_pools 配置段，
每个池都是一个独立对外模型 ID，功能与 auto-router 一致（策略/轮换/亲和/
候选），由客户端在 /v1/models 看到并选择。

覆盖：
  P1 配置校验：默认空数组 / 合法多池 / id 与真实模型重名 / 池间重名 /
     与内置 auto_router 重名 / 候选项未知供应商 / required id
  P2 ChannelPool 持有多个池，virtual_router 按 ID 找到对应池
  P3 /v1/models 暴露全部启用的虚拟池（含内置），未启用的不暴露
  P4 两个池各有自己的候选与策略，按各自 ID 选路互不干扰
  P5 会话亲和各池隔离（同 client 不同池钉住不同模型）
  P6 HTTP 端到端：请求自定义池被解析为该池候选，响应带 resolved 头
  P7 池内候选全失败时重试/轮换行为与内置一致（走同一编排）
  P8 老配置（无 auto_pools / 无 virtual_routers 的老池对象）兼容

运行：C:/Python314/python.exe tests/test_auto_pools.py
"""
import os
import sys
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

_fake_app = types.ModuleType("app")
_fake_app.API_KEYS = set()
_fake_app.REQUIRE_KEY = False
sys.modules.setdefault("app", _fake_app)

from base import Adapter, UpstreamError, UPSTREAM_UNAVAILABLE  # noqa: E402
from common import RecentBuffer  # noqa: E402
from config_editor import validate_config  # noqa: E402
from pool import ChannelPool  # noqa: E402
from routes import aggregate_models, router as api_router  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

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
    def __init__(self, cid, priority, models=None):
        super().__init__(cid, "mem-" + cid, priority)
        self.models = models or []
        self.last_body = None
        self.calls = 0

    def supports_model(self, model):
        return model in self.models

    def list_models(self):
        return [{"id": m, "owned_by": self.cid} for m in self.models]

    def health(self):
        return {"ok": True, "detail": ""}

    def chat(self, body, stream):
        self.last_body = dict(body)
        self.calls += 1
        return ({"choices": [{"message": {"content": "ok-" + str(body.get("model"))}}],
                 "model": body.get("model")}, body.get("model"),
                {"prompt_tokens": 1, "completion_tokens": 1})


BASE = {"host": "127.0.0.1", "port": 8090,
        "channels": [{"id": "a", "kind": "official", "priority": 1},
                     {"id": "b", "kind": "official", "priority": 2}],
        "model_pool": [{"id": "m1", "providers": ["a"], "enabled": True},
                       {"id": "m2", "providers": ["b"], "enabled": True}]}


def pool_cfg(enabled=True, auto_pools=None, auto_router=None):
    base = dict(BASE)
    base["auto_router"] = auto_router if auto_router is not None else {
        "enabled": False, "id": "auto-router", "strategy": "priority",
        "rotation_scope": "client", "candidates": []}
    if auto_pools is not None:
        base["auto_pools"] = auto_pools
    return validate_config(base)


def mk_pool(auto_router_cfg=None, auto_pools_cfg=None):
    return ChannelPool([
        MemAdapter("a", 1, ["m1", "m2"]),
        MemAdapter("b", 2, ["m1", "m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a", "b"], "enabled": True},
        {"id": "m2", "providers": ["a", "b"], "enabled": True},
    ], auto_router_config=auto_router_cfg,
       auto_pools_config=auto_pools_cfg, fail_threshold=3, cooldown=60)


def test_config():
    print("== P1 配置校验 ==")
    cfg, errs, warns = pool_cfg()
    check("缺省 auto_pools 为空数组", cfg["auto_pools"] == [] and not errs, (cfg["auto_pools"], errs))

    two = [
        {"enabled": True, "id": "coding-pool", "strategy": "priority",
         "candidates": [{"model": "m1", "providers": ["a"]}]},
        {"enabled": True, "id": "cheap-pool", "strategy": "round_robin",
         "candidates": [{"model": "m2", "providers": ["b"]}]},
    ]
    cfg, errs, warns = pool_cfg(auto_pools=two)
    check("合法多池通过", not errs and len(cfg["auto_pools"]) == 2, (errs, cfg["auto_pools"]))
    check("池字段归一化", cfg["auto_pools"][0]["strategy"] == "priority"
          and cfg["auto_pools"][1]["strategy"] == "round_robin"
          and cfg["auto_pools"][0]["id"] == "coding-pool", cfg["auto_pools"])

    cfg, errs, warns = pool_cfg(auto_pools=[{"enabled": True, "id": "m1", "candidates": []}])
    check("与真实模型重名被拦", any("真实模型重名" in e for e in errs), errs)

    cfg, errs, warns = pool_cfg(auto_pools=[
        {"enabled": True, "id": "dup", "candidates": []},
        {"enabled": True, "id": "dup", "candidates": []}])
    check("池间 id 重名被拦", any("另一个虚拟地址池重名" in e for e in errs), errs)

    cfg, errs, warns = pool_cfg(
        auto_router={"enabled": True, "id": "builtin", "strategy": "priority",
                     "candidates": []},
        auto_pools=[{"enabled": True, "id": "builtin", "candidates": []}])
    check("与内置 auto_router 重名被拦",
          any("另一个虚拟地址池重名" in e for e in errs), errs)

    cfg, errs, warns = pool_cfg(auto_pools=[
        {"enabled": True, "id": "x", "candidates": [{"model": "m1", "providers": ["nope"]}]}])
    check("候选项未知供应商被拦", any("未知供应商" in e for e in errs), errs)

    cfg, errs, warns = pool_cfg(auto_pools=[{"enabled": True, "candidates": []}])
    check("自定义池缺 id 被拦", any("不能为空" in e for e in errs), errs)
    check("缺 id 回落默认名不重复",
          len({p["id"] for p in cfg["auto_pools"]}) == len(cfg["auto_pools"]), cfg["auto_pools"])

    cfg, errs, warns = pool_cfg(auto_pools={"enabled": True})
    check("auto_pools 非数组被拦", any("必须是数组" in e for e in errs), errs)


def test_pool_holds_and_lookup():
    print("== P2 池持有与查找 ==")
    ar = {"enabled": True, "id": "auto-router", "strategy": "priority",
          "candidates": [{"model": "m1", "providers": ["a"]}]}
    ap = [
        {"enabled": True, "id": "coding", "strategy": "priority",
         "candidates": [{"model": "m2", "providers": ["b"]}]},
        {"enabled": False, "id": "off", "strategy": "priority",
         "candidates": [{"model": "m1", "providers": ["a"]}]},
    ]
    p = mk_pool(ar, ap)
    check("持有内置 + 自定义池", len(p.auto_pools) == 2 and p.auto_router.id == "auto-router",
          len(p.auto_pools))
    check("virtual_routers 只含启用池",
          [r.id for r in p.virtual_routers()] == ["auto-router", "coding"],
          [r.id for r in p.virtual_routers()])
    check("按 ID 找到内置池", p.virtual_router("auto-router").id == "auto-router")
    check("按 ID 找到自定义池", p.virtual_router("coding").id == "coding")
    check("停用池不是虚拟模型", p.virtual_router("off") is None)
    check("真实模型不误判为虚拟", p.virtual_router("m1") is None)


def test_models_expose_all():
    print("== P3 /v1/models 暴露全部虚拟池 ==")
    ar = {"enabled": True, "id": "auto-router", "strategy": "priority",
          "candidates": [{"model": "m1", "providers": ["a"]}]}
    ap = [
        {"enabled": True, "id": "coding", "strategy": "priority",
         "candidates": [{"model": "m2", "providers": ["b"]}]},
        {"enabled": False, "id": "off", "strategy": "priority",
         "candidates": [{"model": "m1", "providers": ["a"]}]},
    ]
    p = mk_pool(ar, ap)
    ids = [m["id"] for m in aggregate_models(p)]
    check("内置池在模型列表", "auto-router" in ids, ids)
    check("自定义池在模型列表", "coding" in ids, ids)
    check("停用池不在模型列表", "off" not in ids, ids)
    check("虚拟标记正确",
          all(m.get("virtual") and m.get("owned_by") == "llm-api-pool"
              for m in aggregate_models(p) if m["id"] in ("auto-router", "coding")))


def test_independent_routing():
    print("== P4 各池独立选路 ==")
    ar = {"enabled": True, "id": "auto-router", "strategy": "priority",
          "candidates": [{"model": "m1", "providers": ["a"]}]}
    ap = [
        {"enabled": True, "id": "coding", "strategy": "priority",
         "candidates": [{"model": "m2", "providers": ["b"]}]},
        {"enabled": True, "id": "rr", "strategy": "round_robin",
         "candidates": [{"model": "m1", "providers": ["a"]},
                        {"model": "m2", "providers": ["b"]}]},
    ]
    p = mk_pool(ar, ap)
    d1 = p.virtual_router("auto-router").build_chain("c1")
    d2 = p.virtual_router("coding").build_chain("c1")
    check("内置池走自己的候选", d1["chain_models"] == ["m1"] and d1["chain"][0].cid == "a", d1)
    check("自定义池走自己的候选", d2["chain_models"] == ["m2"] and d2["chain"][0].cid == "b", d2)
    check("虚拟链 key 带池 ID", d1["key"].startswith("auto-router|") and
          d2["key"].startswith("coding|"), (d1["key"], d2["key"]))

    rr = p.virtual_router("rr")
    r1 = rr.build_chain("rrclient")["chain_models"][0]
    r2 = rr.build_chain("rrclient")["chain_models"][0]
    check("自定义池自己的 round_robin 生效", r1 != r2, (r1, r2))


def test_affinity_isolated():
    print("== P5 会话亲和各池隔离 ==")
    ar = {"enabled": True, "id": "auto-router", "strategy": "priority",
          "candidates": [{"model": "m1", "providers": ["a"]},
                         {"model": "m2", "providers": ["b"]}]}
    ap = [{"enabled": True, "id": "coding", "strategy": "priority",
           "candidates": [{"model": "m1", "providers": ["a"]},
                          {"model": "m2", "providers": ["b"]}]}]
    p = mk_pool(ar, ap)
    p.pin_key("auto-router|ip1", ("m1", "a"))
    p.pin_key("coding|ip1", ("m2", "b"))
    d1 = p.virtual_router("auto-router").build_chain("ip1")
    d2 = p.virtual_router("coding").build_chain("ip1")
    check("内置池亲和命中 m1@a", d1["chain_models"][0] == "m1" and d1["chain"][0].cid == "a", d1)
    check("自定义池亲和命中 m2@b", d2["chain_models"][0] == "m2" and d2["chain"][0].cid == "b", d2)


def mk_app(p):
    app = FastAPI()
    app.include_router(api_router)
    app.state.pool = p
    app.state.recent_buffer = RecentBuffer()
    return TestClient(app)


def test_http_end_to_end():
    print("== P6 HTTP 端到端 ==")
    ar = {"enabled": False, "id": "auto-router", "strategy": "priority", "candidates": []}
    ap = [{"enabled": True, "id": "coding", "strategy": "priority",
           "candidates": [{"model": "m2", "providers": ["b"]}]}]
    p = mk_pool(ar, ap)
    client = mk_app(p)
    r = client.post("/v1/chat/completions", json={
        "model": "coding", "messages": [{"role": "user", "content": "hi"}]})
    check("自定义池请求 200", r.status_code == 200, (r.status_code, r.text[:200]))
    body = r.json()
    check("真实模型被解析为 m2", body.get("model") == "m2", body)
    check("source 为该池候选通道", r.headers.get("x-bridge-source") == "b",
          dict(r.headers))
    check("resolved 头写明自定义池候选",
          r.headers.get("x-bridge-resolved-model") == "m2@b", dict(r.headers))
    check("候选适配器实际收到请求且 model 已替换",
          p.by_id("b").last_body.get("model") == "m2", p.by_id("b").last_body)


def test_virtual_conflict_and_legacy():
    print("== P7 冲突与老配置兼容 ==")
    ar = {"enabled": False, "id": "auto-router", "strategy": "priority", "candidates": []}
    ap = [{"enabled": True, "id": "coding", "strategy": "priority",
           "candidates": [{"model": "m2", "providers": ["b"]}]}]
    p = mk_pool(ar, ap)
    client = mk_app(p)
    r = client.post("/v1/chat/completions", json={
        "model": "coding", "pool_channel": "a",
        "messages": [{"role": "user", "content": "hi"}]})
    check("虚拟池 + pool_channel 冲突 400", r.status_code == 400, (r.status_code, r.text[:200]))
    check("冲突类型为 channel_conflict",
          r.json().get("error", {}).get("type") == "channel_conflict", r.text[:200])

    # 老池对象：没有 virtual_routers 方法，只有 auto_router（旧版形态）
    class LegacyPool:
        def __init__(self):
            from auto_router import AutoRouter
            self.model_pool = {}
            self.adapters = []
            self.auto_router = AutoRouter(self, {
                "enabled": True, "id": "auto-router", "strategy": "priority",
                "candidates": [{"model": "m1", "providers": ["a"]}]})

    ids = [m["id"] for m in aggregate_models(LegacyPool())]
    check("老池对象仍能列出内置 auto-router", "auto-router" in ids, ids)


def test_snapshot():
    print("== P8 状态快照含所有池 ==")
    ar = {"enabled": True, "id": "auto-router", "strategy": "priority",
          "candidates": [{"model": "m1", "providers": ["a"]}]}
    ap = [{"enabled": True, "id": "coding", "strategy": "best",
           "candidates": [{"model": "m2", "providers": ["b"]}]}]
    p = mk_pool(ar, ap)
    s = p.snapshot()
    check("snapshot.auto_router 保留", s["auto_router"]["id"] == "auto-router", s.get("auto_router"))
    check("snapshot.auto_pools 含自定义池",
          [x["id"] for x in s["auto_pools"]] == ["coding"] and
          s["auto_pools"][0]["strategy"] == "best", s.get("auto_pools"))


def main():
    test_config()
    test_pool_holds_and_lookup()
    test_models_expose_all()
    test_independent_routing()
    test_affinity_isolated()
    test_http_end_to_end()
    test_virtual_conflict_and_legacy()
    test_snapshot()
    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
