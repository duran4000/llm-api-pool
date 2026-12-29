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
  P9 管理页统一界面：内置池与自定义池同一套字段，内置池不可删除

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
from config_editor import validate_config, model_metadata_targets  # noqa: E402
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

    # 能力/上下文属于候选模型自己的展示元数据：不在默认资源池登记的模型
    # （如只在 coding-plan 里的 MiniMax-M4）也必须能随配置保存、刷新后还在。
    cfg, errs, warns = pool_cfg(auto_pools=[{
        "enabled": True, "id": "coding-plan", "candidates": [{
            "model": "m1", "providers": ["a"], "capabilities": ["text", "image"],
            "image_data_uri": False, "context_length": 131072,
            "context_probe": {"context": 131072, "source": "preflight",
                              "method": "preflight", "detail": "",
                              "checked_at": 1700000000, "cid": "a"},
        }]}])
    cand = cfg["auto_pools"][0]["candidates"][0]
    check("自定义池候选能力/上下文随配置保留",
          not errs and cand.get("capabilities") == ["text", "image"]
          and cand.get("image_data_uri") is False
          and cand.get("context_length") == 131072
          and cand.get("context_probe", {}).get("context") == 131072, (errs, cand))
    targets = model_metadata_targets(cfg, "m1")
    check("探测写回同时命中默认池与虚拟池候选", len(targets) == 2, targets)

    cfg, errs, warns = pool_cfg(auto_router={
        "enabled": True, "id": "auto-router", "candidates": [{
            "model": "m2", "providers": ["b"], "capabilities": ["text", "image"]}]})
    builtin_cand = cfg["auto_router"]["candidates"][0]
    check("内置池候选能力同样保留",
          not errs and builtin_cand.get("capabilities") == ["text", "image"],
          (errs, builtin_cand))

    cfg, errs, warns = pool_cfg(auto_pools=[{"enabled": True, "candidates": []}])
    check("自定义池缺 id 被拦", any("不能为空" in e for e in errs), errs)
    check("缺 id 回落默认名不重复",
          len({p["id"] for p in cfg["auto_pools"]}) == len(cfg["auto_pools"]), cfg["auto_pools"])

    cfg, errs, warns = pool_cfg(auto_pools={"enabled": True})
    check("auto_pools 非数组被拦", any("必须是数组" in e for e in errs), errs)

    # 每池独立优先模型：数组/逗号串归一化；缺省 None=回退全局，显式 []=不用。
    cfg, errs, warns = pool_cfg(auto_pools=[{
        "enabled": True, "id": "pref", "candidates": [],
        "preferred_models": "m2@a, m1, m2@a"}])
    check("池优先模型归一化去重",
          not errs and cfg["auto_pools"][0]["preferred_models"] == ["m2@a", "m1"],
          (errs, cfg["auto_pools"][0].get("preferred_models")))
    cfg, errs, warns = pool_cfg(auto_pools=[
        {"enabled": True, "id": "no-pref", "candidates": []},
        {"enabled": True, "id": "empty-pref", "candidates": [], "preferred_models": []}])
    check("池优先模型缺省回退/显式清空两种口径",
          cfg["auto_pools"][0]["preferred_models"] is None
          and cfg["auto_pools"][1]["preferred_models"] == [], cfg["auto_pools"])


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


def test_per_pool_preferred_models():
    print("== P10 每池独立优先模型（选路覆盖/回退/清空） ==")
    # 两个池候选相同（m1 可由 a/b 提供），靠各自 preferred_models 选不同供应商。
    ap = [
        {"enabled": True, "id": "want-a", "strategy": "priority",
         "preferred_models": ["m1@a"],
         "candidates": [{"model": "m1", "providers": ["a", "b"]}]},
        {"enabled": True, "id": "want-b", "strategy": "priority",
         "preferred_models": ["m1@b"],
         "candidates": [{"model": "m1", "providers": ["a", "b"]}]},
        {"enabled": True, "id": "fallback", "strategy": "priority",
         "candidates": [{"model": "m1", "providers": ["a", "b"]}]},
        {"enabled": True, "id": "none", "strategy": "priority",
         "preferred_models": [],
         "candidates": [{"model": "m1", "providers": ["a", "b"]}]},
    ]
    ar = {"enabled": False, "id": "auto-router", "strategy": "priority",
          "candidates": []}
    p = mk_pool(ar, ap)
    d_a = p.virtual_router("want-a").build_chain("c1")
    d_b = p.virtual_router("want-b").build_chain("c1")
    check("want-a 首选 a", d_a["chain"][0].cid == "a", d_a.get("chain"))
    check("want-b 首选 b", d_b["chain"][0].cid == "b", d_b.get("chain"))
    check("路由留痕标注本轮优先模型",
          "preferred_first" in d_b.get("routing", {}), d_b.get("routing"))

    # 回退全局：给 ranker 注入全局名单，fallback 池凑不上自己的就该用全局。
    class FakeRanker:
        enabled = False
        def current_config(self):
            return {"preferred_models": ["m1@b"]}
    p.dynamic_ranker = FakeRanker()
    d_fb = p.virtual_router("fallback").build_chain("c1")
    check("留空池回退全局优先模型", d_fb["chain"][0].cid == "b", d_fb.get("chain"))
    d_none = p.virtual_router("none").build_chain("c1")
    check("显式清空的池不跟全局", d_none["chain"][0].cid == "a", d_none.get("chain"))


def test_candidate_capabilities_used_for_modality():
    print("== P11 虚拟池候选的实测能力参与模态选路 ==")
    # 复现 2026-12-18：coding-plan 候选 MiniMax-M4 实测 capabilities=[text,image]，
    # 但 model_pool 条目里还是旧的 [text]；带图请求被误判「缺图形」跳过。
    img = [{"role": "user", "content": [
        {"type": "text", "text": "hi"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA"}},
    ]}]
    ar = {"enabled": False, "id": "auto-router", "strategy": "priority",
          "candidates": []}
    ap = [{"enabled": True, "id": "coding-plan", "strategy": "priority",
           "candidates": [
               {"model": "m1", "providers": ["a"],
                "capabilities": ["text", "image"], "image_data_uri": True},
               {"model": "m2", "providers": ["b"],
                "capabilities": ["text", "image"], "image_data_uri": False},
           ]}]
    p = mk_pool(ar, ap)
    cand = p.virtual_router("coding-plan").candidates[0]
    check("候选自带能力在归一化后保留",
          cand.get("capabilities") == ["text", "image"]
          and cand.get("image_data_uri") is True, cand)
    d = p.virtual_router("coding-plan").build_chain("vip", body={"messages": img})
    check("候选实测支持图形时带图请求不被判缺图形",
          d["chain_models"] == ["m1"], (d.get("chain_models"), d.get("routing")))
    check("候选自带的图形能力是整个模型的事实（并集）",
          p.model_capabilities("m1") == {"text", "image"}, p.model_capabilities("m1"))
    check("内联图片按候选自己的 image_data_uri=false 跳过",
          any(s["model"] == "m2" and "内联" in s["reason"]
              for s in d["routing"]["skipped"]), d["routing"])

    # 反向对照：两处都没图形能力（旧行为）时仍必须跳过，守卫没失效。
    ap_plain = [{"enabled": True, "id": "plain", "strategy": "priority",
                 "candidates": [{"model": "m1", "providers": ["a"]}]}]
    p_plain = mk_pool(ar, ap_plain)
    d_plain = p_plain.virtual_router("plain").build_chain(
        "vip", body={"messages": img})
    check("没登记图形能力的候选仍被跳过",
          any("缺图形" in s["reason"] for s in d_plain["routing"]["skipped"]),
          d_plain["routing"])

    app_p = mk_app(p)
    r = app_p.post("/v1/chat/completions", json={
        "model": "coding-plan", "messages": img})
    check("HTTP 端到端带图请求落到候选 m1@a",
          r.status_code == 200 and r.headers.get("x-bridge-resolved-model") == "m1@a",
          (r.status_code, r.headers.get("x-bridge-resolved-model"), r.text[:200]))


def test_virtual_context_window_per_pool():
    print("== P12 虚拟池对外窗口按本池候选自己的实测值取最小 ==")
    # 复现 2026-12-18：coding-plan 候选都是 1048576，但 /v1/models 报 389120，
    # 因为 min 取了整个 model_pool（含不在本池候选里的 dsv4.1-flash 389120）。
    ar = {"enabled": False, "id": "auto-router", "strategy": "priority",
          "candidates": []}
    ap = [
        {"enabled": True, "id": "coding-plan", "strategy": "priority",
         "candidates": [
             {"model": "m1", "providers": ["a"], "context_length": 1048576},
             {"model": "m2", "providers": ["b"]},
         ]},
        {"enabled": True, "id": "tiny", "strategy": "priority",
         "candidates": [{"model": "m1", "providers": ["a"]}]},
    ]
    p = ChannelPool([
        MemAdapter("a", 1, ["m1", "m2"]),
        MemAdapter("b", 2, ["m1", "m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True, "context_length": 1048576},
        {"id": "m2", "providers": ["b"], "enabled": True, "context_length": 1048576},
        # 不在任何虚拟池候选里的模型，窗口很小也不能拖低虚拟池对外上报
        {"id": "m3", "providers": ["a"], "enabled": True, "context_length": 389120},
    ], auto_router_config=ar, auto_pools_config=ap, fail_threshold=3, cooldown=60)

    cand = p.virtual_router("coding-plan").candidates[0]
    check("候选自带实测窗口归一化后保留",
          cand.get("context_length") == 1048576, cand)

    by_id = {m["id"]: m for m in aggregate_models(p)}
    check("虚拟池窗口取本池候选最小（缺候选值的回退资源池条目）",
          by_id["coding-plan"].get("context_length") == 1048576,
          by_id["coding-plan"])
    check("不在候选里的低窗口模型不参与该池最小值",
          by_id["coding-plan"].get("context_length") != 389120,
          by_id["coding-plan"])
    check("另一池仍按自己的候选算",
          by_id["tiny"].get("context_length") == 1048576, by_id["tiny"])

    # 反向对照：候选自己写的窗口确实参与最小值（不是永远回退资源池条目）
    ap2 = [{"enabled": True, "id": "cand-win", "strategy": "priority",
            "candidates": [
                {"model": "m1", "providers": ["a"], "context_length": 131072},
                {"model": "m2", "providers": ["b"], "context_length": 1048576},
            ]}]
    p2 = mk_pool(ar, ap2)
    by2 = {m["id"]: m for m in aggregate_models(p2)}
    check("候选自带窗口优先于资源池条目（取最小 131072）",
          by2["cand-win"].get("context_length") == 131072, by2["cand-win"])

    # 无任何实测值时不瞎报窗口
    p3 = mk_pool(ar, [{"enabled": True, "id": "no-ctx", "strategy": "priority",
                       "candidates": [{"model": "m1", "providers": ["a"]}]}])
    by3 = {m["id"]: m for m in aggregate_models(p3)}
    check("全无实测窗口时虚拟池不报 context_length",
          "context_length" not in by3["no-ctx"], by3["no-ctx"])


def test_candidate_disabled_flag():
    print("== P13 虚拟池候选取消勾选（enabled=false）不参与选路且能落盘 ==")
    # 复现 2026-12-24：inner-only 池里取消勾选 glm-5.3-flash → 保存全部配置无效。
    # 根因：前端 poolCandidatesToConfig 只透传 POOL_META_KEYS，把 enabled 丢了；
    # 后端 _validate_virtual_pool 也不认候选 enabled；_normalize_candidates 没保留它。
    ap = [{"enabled": True, "id": "inner-only", "strategy": "priority",
           "candidates": [
               {"model": "m1", "providers": ["a"]},
               {"model": "m2", "providers": ["b"], "enabled": False},
           ]}]
    cfg, errs, warns = pool_cfg(auto_pools=ap)
    cands = cfg["auto_pools"][0]["candidates"]
    check("校验保留候选 enabled=false",
          not errs and cands[1].get("enabled") is False, (errs, cands))
    check("未写的候选默认视为启用（不强行补 false）",
          cands[0].get("enabled", True) is True, cands[0])

    ar = {"enabled": False, "id": "auto-router", "strategy": "priority",
          "candidates": []}
    p = mk_pool(ar, cfg["auto_pools"])
    r = p.virtual_router("inner-only")
    check("归一化后候选保留 enabled=false",
          r.candidates[1].get("enabled") is False
          and r.candidates[1]["model"] == "m2", r.candidates)
    d = r.build_chain("c1")
    check("被勾掉的候选不参与选路", d["chain_models"] == ["m1"], d.get("chain_models"))
    ap2 = [{"enabled": True, "id": "win", "strategy": "priority",
            "candidates": [
                {"model": "m1", "providers": ["a"], "context_length": 1048576},
                {"model": "m2", "providers": ["b"], "context_length": 131072,
                 "enabled": False},
            ]}]
    p2 = mk_pool(ar, ap2)
    by = {m["id"]: m for m in aggregate_models(p2)}
    check("被勾掉的候选不参与对外窗口取最小",
          by["win"].get("context_length") == 1048576, by["win"])
    desc = p2.virtual_router("win").describe()
    check("describe 保留候选 enabled 状态",
          desc["candidates"][1]["model"] == "m2"
          and desc["candidates"][1].get("enabled") is False, desc["candidates"])
    check("candidate_count 不算被勾掉的候选", desc["candidate_count"] == 1, desc)
    # 前端两处候选映射必须透传 enabled（本次 bug 的根因就在 poolCandidatesToConfig 丢字段）
    html = open(os.path.join(os.path.dirname(__file__), "..", "app", "ui", "admin.html"),
                encoding="utf-8").read()
    check("前端保存候选带上 enabled",
          "if (c.enabled !== undefined) e.enabled = c.enabled !== false;" in html
          and html.count("if (c.enabled !== undefined) e.enabled = c.enabled !== false;") == 2, "")
    # 后端总览 pool_views 的虚拟池行要按候选 enabled 上报（停用行标灰）
    import admin_routes as _ar
    src = open(_ar.__file__, encoding="utf-8").read()
    check("总览虚拟池行按候选 enabled 上报",
          'meta.get("enabled", True) is not False' in src, "")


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


def test_admin_ui_unified():
    print("== P9 管理页：资源池与虚拟池合并为单页 ==")
    path = os.path.join(os.path.dirname(__file__), "..", "app", "ui", "admin.html")
    raw = open(path, "rb").read()
    check("admin.html 仍为纯 CRLF",
          raw.count(b"\r\n") == raw.count(b"\n") and b"\r\r\n" not in raw and
          raw.count(b"\r") == raw.count(b"\r\n"))
    html = raw.decode("utf-8")

    # 两个页面合并：没有 vpool 分页，只有 page-pool
    check("虚拟池分页已移除", '<div class="tab" data-page="vpool">虚拟池</div>' not in html and
          'id="page-vpool"' not in html and 'data-page="vpool"' not in html)
    check("资源池单页存在", html.count('id="page-pool"') == 1)
    check("基础设置里已无手打候选卡片", "虚拟地址池（不绑定供应商）" not in html)
    for token in ("renderVPool(", "collectVPoolDetail(", "vpoolCurrent",
                  "addVPoolModel(", "toggleVPoolAddForm(", "vpool-cand-list",
                  "vpoolResourcePairs", "addResourceModelsToVPool", "toggleVPickAll"):
        check("旧引用已移除: " + token, token not in html)

    # 顶部池切换条：默认池内置不可删、自定义池可增删，内置池不出现在切换列表
    check("池切换条存在", 'id="pool-switcher"' in html and 'renderPoolSwitcher()' in html)
    check("内置池标记 builtin 但不出现在切换列表",
          'BUILTIN_POOL_DEFAULT' in html and 'builtin: true' in html and
          'if (i === 0) return;' in html and
          'auto-router（内置）不可删除' in html)
    check("切换条第一项显示为 auto-router",
          'const tabs = [{i: -1, label: "auto-router"}];' in html)
    check("页面不再出现「默认资源池」旧叫法",
          "默认资源池" not in html)
    check("新增/删除池入口", 'onclick="addVPool()"' in html and
          'onclick="removeVPool()"' in html and 'poolCur <= 0' in html)
    check("选中池时整套界面刷新（配置不再不跟随）",
          'function selectPool(idx)' in html and
          'renderPoolSwitcher();' in html and 'renderPoolSettings();' in html and
          'renderResourcePool();' in html and
          'if (pr) pr.style.display = "none";' in html)
    check("设置字段随切换刷新/收集",
          'function renderPoolSettings()' in html and
          'function collectVPoolSettings()' in html and
          '#vpool-settings [data-vk]' in html)

    # 默认池与自定义池共用同一套模型管理：检测加入、拖动/▲▼/移除、能力/上下文
    check("当前池模型数组抽象", 'function currentPoolItems()' in html and
          'function setCurrentPoolItems(arr)' in html and
          'const list = currentPoolItems();' in html)
    check("检测加入作用于当前池", '选中的加入当前池' in html and
          'const found = list.find(x => x.id === m.id);' in html and
          'list.push(entry);' in html)
    check("共用拖动/▲▼/移除", 'poolDragStart(event, ${i})' in html and
          'movePool(${i}, -1)' in html and 'removePoolModel(${i})' in html)
    check("自定义池候选映射回 {model, providers}",
          'model: c.id || c.model, providers: (c.providers || []).slice()' in html)

    # 实测元数据必须跟着候选走：只在内存 item 上改一下，保存全部配置后照样丢。
    for token in ("const POOL_META_KEYS = [\"capabilities\", \"image_data_uri\",",
                  "function poolCandidatesFromConfig(", "function syncModelMeta(",
                  "function poolCandidatesToConfig(", "syncModelMeta(item.id, meta)"):
        check("候选元数据随配置落盘: " + token, token in html)
    check("内置池候选也经同一映射保存",
          'builtinPool.candidates = poolCandidatesToConfig(builtinPool.candidates)' in html)
    check("模型健康状态从所有池的行聚合（虚拟池候选不再未检测）",
          'for (const v of (d.pool_views || []))' in html and
          'if (Array.isArray(m.model_health)) nextMH[m.id] = m.model_health;' in html)

    # 每池独立优先模型：内置池与自定义池各有输入框，留空回退全局、'-' 显式清空
    check("自定义池设置有本池优先模型输入框",
          'data-vk="preferred_models"' in html and
          "bp.preferred_models == null" in html and
          "(v === \"-\" ? []" in html)
    check("内置 auto-router 有独立优先模型框",
          'id="builtin-preferred"' in html and 'id="cfg-builtin-preferred"' in html and
          'function collectBuiltinPreferred()' in html)
    check("全局优先模型标注为回退口径",
          "全局优先模型（auto-router / 各池留空时沿用）" in html)

    # 提交时仍拆回两段配置，保持后端结构不变
    check("提交拆回 auto_router 与 auto_pools",
          'auto_router: builtinPool' in html and
          'auto_pools: customPools' in html and
          'allPools.slice(1)' in html)

    # 字段说明对齐
    for label in ("priority（资源池优先级 + 熔断轮换）",
                  "client（每个客户端各自轮换）",
                  "各池独立计算",
                  "不能与真实模型或其它池重名"):
        check("统一字段说明: " + label, label in html)


def main():
    test_config()
    test_pool_holds_and_lookup()
    test_models_expose_all()
    test_independent_routing()
    test_affinity_isolated()
    test_http_end_to_end()
    test_virtual_conflict_and_legacy()
    test_per_pool_preferred_models()
    test_candidate_capabilities_used_for_modality()
    test_virtual_context_window_per_pool()
    test_candidate_disabled_flag()
    test_snapshot()
    test_admin_ui_unified()
    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
