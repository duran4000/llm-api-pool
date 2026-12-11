"""
虚拟 auto 模型回归测试（纯内存，无真实上游）

覆盖：
  V1 配置校验：默认关闭 / id 冲突 / 策略与候选项校验
  V2 /v1/models：虚拟模型条目不绑定供应商
  V3 priority 选路：按资源池顺序，chain_models 与 chain 对齐
  V4 熔断跳过 + 失败轮换到下一候选
  V5 round_robin 按客户端轮换
  V6 HTTP 端到端：虚拟模型请求被解析为真实模型，应答带 resolved 头
  V7/V8 流式 usage：解析 SSE 统计帧；没有统计帧时注入 include_usage 并本地估算

运行：C:/Python314/python.exe tests/test_auto_router.py
"""
import os
import sys
import time
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

# routes._check_auth 按需 import app；用空 keys 的假模块跳过鉴权，避免加载真实配置
_fake_app = types.ModuleType("app")
_fake_app.API_KEYS = set()
_fake_app.REQUIRE_KEY = False
sys.modules.setdefault("app", _fake_app)

from base import Adapter, UpstreamError, UPSTREAM_UNAVAILABLE  # noqa: E402
from common import RecentBuffer  # noqa: E402
from config_editor import validate_config  # noqa: E402
from pool import ChannelPool  # noqa: E402
from routes import aggregate_models, router  # noqa: E402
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
    def __init__(self, cid, priority, models=None, fail_times=0):
        super().__init__(cid, "mem-" + cid, priority)
        self.models = models or ["m1"]
        self.fail_times = fail_times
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
        if self.calls <= self.fail_times:
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "boom")
        return {"choices": [{"message": {"content": "ok"}}], "model": body.get("model")}, \
            body.get("model"), {"prompt_tokens": 1, "completion_tokens": 1}


AUTO_CFG = {"enabled": True, "id": "auto-router", "strategy": "priority",
            "rotation_scope": "client", "candidates": []}


def make_pool(strategy="priority", scope="client"):
    cfg = dict(AUTO_CFG, strategy=strategy, rotation_scope=scope)
    return ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
    ], auto_router_config=cfg, fail_threshold=1, cooldown=60)


def main():
    print("== V1 配置校验 ==")
    base = {"host": "127.0.0.1", "port": 8090,
            "channels": [{"id": "a", "kind": "official", "priority": 1}],
            "model_pool": [{"id": "m1", "providers": ["a"], "enabled": True}]}
    cfg, errs, warns = validate_config(base)
    check("无 auto_router 段保持关闭", cfg["auto_router"]["enabled"] is False, cfg["auto_router"])

    ok = dict(base, auto_router=dict(AUTO_CFG))
    cfg, errs, warns = validate_config(ok)
    check("合法配置通过", not errs and cfg["auto_router"]["enabled"] is True, (errs, warns))

    clash = dict(base, auto_router={"enabled": True, "id": "m1"})
    cfg, errs, warns = validate_config(clash)
    check("与真实模型重名被拦", any("重名" in e for e in errs), errs)

    bad = dict(base, auto_router={"enabled": True, "strategy": "whatever",
                                  "candidates": [{"model": "m1", "providers": ["nope"]}]})
    cfg, errs, warns = validate_config(bad)
    check("非法策略回落 priority", cfg["auto_router"]["strategy"] == "priority", cfg["auto_router"])
    check("候选项未知供应商被拦", any("未知供应商" in e for e in errs), errs)

    caps_cfg = dict(base, model_pool=[{"id": "m1", "providers": ["a"],
                                       "enabled": True,
                                       "capabilities": ["text", "image", "audio"]}])
    cfg, errs, warns = validate_config(caps_cfg)
    check("多能力字段保留", cfg["model_pool"][0]["capabilities"] == ["text", "image", "audio"],
          cfg["model_pool"])
    cfg_u, errs_u, _ = validate_config(dict(base, model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True,
         "capabilities": ["text", "image"], "image_data_uri": False}]))
    check("image_data_uri=false 保留",
          cfg_u["model_pool"][0].get("image_data_uri") is False, cfg_u["model_pool"])
    old_cfg = dict(base, model_pool=[{"id": "m1", "providers": ["a"],
                                      "enabled": True, "multimodal": True}])
    cfg, errs, warns = validate_config(old_cfg)
    check("旧 multimodal 平滑迁移", cfg["model_pool"][0]["capabilities"] == ["text", "image"],
          cfg["model_pool"])

    print("== V2 /v1/models 虚拟条目 ==")
    p = make_pool()
    models = aggregate_models(p)
    virt = [m for m in models if m["id"] == "auto-router"]
    check("虚拟模型出现在列表", len(virt) == 1, [m["id"] for m in models])
    check("虚拟模型不绑定供应商", virt[0]["channel"] is None and virt[0]["virtual"] is True,
          virt[0])
    check("虚拟模型 owner 是池自身", virt[0]["owned_by"] == "llm-api-pool", virt[0])
    check("真实模型仍带供应商", any(m["id"] == "m1@a" for m in models), [m["id"] for m in models])

    print("== V3 priority 选路 ==")
    d = p.auto_router.build_chain("ip1")
    check("虚拟模型出链成功", d["ok"] and d["virtual"], d)
    check("候选按资源池顺序", [a.cid for a in d["chain"]] == ["a", "b"], d)
    check("chain_models 与 chain 对齐", d["chain_models"] == ["m1", "m2"], d)

    print("== V3b 图片请求跳过纯文本模型 ==")
    pm = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True, "capabilities": ["text"]},
        {"id": "m2", "providers": ["b"], "enabled": True,
         "capabilities": ["text", "image"]},
    ], auto_router_config=AUTO_CFG)
    img_messages = [{"role": "user", "content": [
        {"type": "text", "text": "hi"},
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA"}},
    ]}]
    d_text = pm.auto_router.build_chain("vip", body={"messages": []})
    d_img = pm.auto_router.build_chain("vip", body={"messages": img_messages})
    check("纯文本请求仍按优先级", d_text["chain_models"] == ["m1", "m2"], d_text)
    check("图片请求跳过纯文本模型", d_img["chain_models"] == ["m2"], d_img)
    check("选路记录纯文本模态", d_text["routing"]["modalities"] == ["text"],
          d_text["routing"])
    check("图片请求记录图形模态和内联标记",
          d_img["routing"]["modalities"] == ["text", "image"]
          and d_img["routing"]["data_uri"] is True, d_img["routing"])
    check("记录纯文本模型的淘汰原因",
          any(s["model"] == "m1" and "图形" in s["reason"]
              for s in d_img["routing"]["skipped"]), d_img["routing"])

    print("== V3c data URI 图片跳过只收 http URL 的模型 ==")
    pm_uri = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True,
         "capabilities": ["text", "image"], "image_data_uri": False},
        {"id": "m2", "providers": ["b"], "enabled": True,
         "capabilities": ["text", "image"]},
    ], auto_router_config=AUTO_CFG)
    uri_messages = [{"role": "user", "content": [
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA"}}]}]
    http_messages = [{"role": "user", "content": [
        {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}]}]
    d_uri = pm_uri.auto_router.build_chain("vip", body={"messages": uri_messages})
    d_http = pm_uri.auto_router.build_chain("vip", body={"messages": http_messages})
    check("data URI 跳过只收 URL 的模型", d_uri["chain_models"] == ["m2"], d_uri)
    check("http URL 仍可用两个模型", d_http["chain_models"] == ["m1", "m2"], d_http)
    check("内联图片记下不收 data URI 的原因",
          any(s["model"] == "m1" and "内联" in s["reason"]
              for s in d_uri["routing"]["skipped"]), d_uri["routing"])
    check("http 图片没有淘汰记录", not d_http["routing"]["skipped"],
          d_http["routing"])
    app_uri = FastAPI()
    app_uri.include_router(router)
    app_uri.state.pool = pm_uri
    app_uri.state.recent_buffer = RecentBuffer()
    ru = TestClient(app_uri).post("/v1/chat/completions", json={
        "model": "m1@a", "messages": uri_messages})
    check("显式请求也给出 data URI 提示",
          ru.status_code == 400 and "data URI" in ru.json()["error"]["message"], ru.text)

    app_virt = FastAPI()
    app_virt.include_router(router)
    app_virt.state.pool = pm_uri
    app_virt.state.recent_buffer = RecentBuffer()
    rv = TestClient(app_virt).post("/v1/chat/completions", json={
        "model": "auto-router", "messages": uri_messages})
    recs = app_virt.state.recent_buffer.snapshot(1)
    check("虚拟模型请求成功落库", rv.status_code == 200, rv.text)
    check("最近请求记录模态与跳过原因",
          bool(recs) and recs[0].get("modalities") == ["text", "image"]
          and recs[0].get("data_uri") is True
          and any("内联" in s for s in recs[0].get("skips", [])), recs)

    pm_audio = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
        MemAdapter("c", 3, ["m3"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True, "capabilities": ["text"]},
        {"id": "m2", "providers": ["b"], "enabled": True,
         "capabilities": ["text", "image"]},
        {"id": "m3", "providers": ["c"], "enabled": True,
         "capabilities": ["text", "audio", "video"]},
    ], auto_router_config=AUTO_CFG)
    audio_messages = [{"role": "user", "content": [
        {"type": "input_audio", "input_audio": {"data": "AAAA", "format": "wav"}},
    ]}]
    d_audio = pm_audio.auto_router.build_chain("vip", body={"messages": audio_messages})
    check("音频请求只落到有音频能力的模型", d_audio["chain_models"] == ["m3"], d_audio)

    app_m = FastAPI()
    app_m.include_router(router)
    app_m.state.pool = pm
    app_m.state.recent_buffer = RecentBuffer()
    rm = TestClient(app_m).post("/v1/chat/completions", json={
        "model": "m1@a", "messages": img_messages})
    check("显式缺能力模型发图片被明确拒绝",
          rm.status_code == 400 and rm.json()["error"]["type"] == "modality_not_supported",
          rm.text)

    print("== V4 熔断跳过 + 失败轮换 ==")
    p2 = make_pool()
    p2.record_failure(p2.by_id("a"), UpstreamError(UPSTREAM_UNAVAILABLE, "x"))
    d2 = p2.auto_router.build_chain("ip2")
    check("熔断供应商被跳过", [a.cid for a in d2["chain"]] == ["b"], d2)

    p3 = ChannelPool([
        MemAdapter("a", 1, ["m1"], fail_times=1),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    d3 = p3.auto_router.build_chain("ip3")
    first = d3["chain"][0]
    try:
        first.chat({"model": "m1"}, stream=False)
    except UpstreamError:
        p3.record_failure(first, UpstreamError(UPSTREAM_UNAVAILABLE, "x"))
    check("失败后仍有下一候选", len(d3["chain"]) == 2 and d3["chain"][1].cid == "b", d3)

    print("== V5 round_robin ==")
    p4 = make_pool(strategy="round_robin")
    c1 = p4.auto_router.build_chain("ip4")["chain"][0].cid
    c2 = p4.auto_router.build_chain("ip4")["chain"][0].cid
    c3 = p4.auto_router.build_chain("ip4")["chain"][0].cid
    check("同客户端轮流切换", (c1, c2, c3) == ("a", "b", "a"), (c1, c2, c3))

    print("== V5b auto-router 会话亲和（模型 + 供应商，10 分钟）==")
    cfg_def, _, _ = validate_config(base)
    check("默认亲和窗口 10 分钟",
          cfg_def["auto_router"]["affinity_window"] == 600,
          cfg_def["auto_router"])
    cfg_set, _, _ = validate_config(dict(base, auto_router=dict(AUTO_CFG, affinity_window=300)))
    check("显式亲和窗口保留", cfg_set["auto_router"]["affinity_window"] == 300,
          cfg_set["auto_router"])

    ps = make_pool()
    ps.pin_key("auto-router|sticky", ("m2", "b"))
    ds = ps.auto_router.build_chain("sticky")
    check("亲和钉住真实模型 + 供应商",
          ds["chain_models"][0] == "m2" and ds["chain"][0].cid == "b", ds)
    check("亲和命中记下模型",
          ds["routing"].get("pinned") == "b"
          and ds["routing"].get("pinned_model") == "m2", ds["routing"])
    ps.pin_key("auto-router|legacy", "b")
    dl = ps.auto_router.build_chain("legacy")
    check("旧纯 cid 亲和值仍兼容",
          dl["chain_models"][0] == "m2" and dl["chain"][0].cid == "b", dl)

    ps.record_failure(ps.by_id("b"), UpstreamError(UPSTREAM_UNAVAILABLE, "x"))
    dm = ps.auto_router.build_chain("sticky")
    check("钉住组合不可用时换模型",
          dm["chain_models"][0] == "m1" and dm["chain"][0].cid == "a", dm)
    check("换模型给出亲和失效原因",
          dm["routing"].get("affinity_miss") == "m2@b", dm["routing"])

    pt = make_pool()
    pt.pin_key("auto-router|timeout", ("m2", "b"))
    k = "auto-router|timeout"
    pt._affinity._map[k] = (("m2", "b"), time.time() - 30)
    check("旧 15 秒窗口已过期", pt._affinity.get(k) is None)
    pt._affinity._map[k] = (("m2", "b"), time.time() - 30)  # 过期读取会清掉条目
    check("auto 的 10 分钟窗口仍命中",
          pt._affinity.get(k, window=pt.auto_router.affinity_window) == ("m2", "b"))

    # 端到端：同一客户端连着两轮，期间资源池顺序反转，仍走上一轮的模型
    pe = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    app_e = FastAPI()
    app_e.include_router(router)
    app_e.state.pool = pe
    app_e.state.recent_buffer = RecentBuffer()
    ce = TestClient(app_e)
    r1 = ce.post("/v1/chat/completions", json={"model": "auto-router", "messages": []})
    pe.model_pool = {
        "m2": {"id": "m2", "providers": ["b"], "enabled": True},
        "m1": {"id": "m1", "providers": ["a"], "enabled": True},
    }
    r2 = ce.post("/v1/chat/completions", json={"model": "auto-router", "messages": []})
    check("两轮请求同源", r1.status_code == 200 and r2.status_code == 200,
          (r1.status_code, r2.status_code))
    check("资源池顺序变了也保持上一轮模型",
          r1.headers.get("X-Bridge-Resolved-Model")
          == r2.headers.get("X-Bridge-Resolved-Model") == "m1@a",
          (r1.headers.get("X-Bridge-Resolved-Model"),
           r2.headers.get("X-Bridge-Resolved-Model")))
    pins = [v[0] for k, v in pe._affinity.snapshot() if k.startswith("auto-router|")]
    check("HTTP 成功后钉的是（模型，供应商）", pins == [("m1", "a")], pins)
    rec_e = app_e.state.recent_buffer.snapshot(1)
    check("最近请求展示亲和模型",
          rec_e and rec_e[0].get("pinned") == "a"
          and rec_e[0].get("pinned_model") == "m1", rec_e)

    print("== V5c 优先模型（套餐模型置顶）==")
    from dynamic_rank import DynamicRanker
    pref_cfg = {"enabled": False, "preferred_models": ["m2@b"]}
    ranker_pref = DynamicRanker(pref_cfg, get_config=lambda: {"dynamic_sort": pref_cfg})
    pp = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
    ], auto_router_config=AUTO_CFG, dynamic_ranker=ranker_pref)
    dp = pp.auto_router.build_chain("pref")
    check("关闭动态排序也置顶优先模型", dp["chain_models"][0] == "m2", dp)
    check("选路记录写明优先置顶",
          dp["routing"].get("preferred_first") == ["m2"], dp["routing"])

    pp.pin_key("auto-router|sticky-pref", ("m1", "a"))
    dy = pp.auto_router.build_chain("sticky-pref")
    check("旧亲和让位给可用优先模型",
          dy["chain_models"][0] == "m2"
          and "让位优先模型" in (dy["routing"].get("affinity_miss") or ""), dy)
    pp.pin_key("auto-router|sticky-pref2", ("m2", "b"))
    dz = pp.auto_router.build_chain("sticky-pref2")
    check("优先组合之间仍保持会话粘滞",
          dz["chain_models"][0] == "m2" and dz["routing"].get("pinned_model") == "m2", dz)

    # 优先名单有序：钉住排在后面的优先模型，要让位给名单更靠前且可用的模型。
    # 复刻真实场景：M3 恢复后不能被上一轮钉住的 auto/coding（同样在名单里）挡住。
    from dynamic_rank import preferred_rank
    ordered_cfg = {"enabled": False,
                   "preferred_models": ["m3@c", "m2@b", "auto@d"]}
    ranker_order = DynamicRanker(ordered_cfg,
                                 get_config=lambda: {"dynamic_sort": ordered_cfg})
    po = ChannelPool([
        MemAdapter("c", 1, ["m3"]),
        MemAdapter("b", 2, ["m2"]),
        MemAdapter("d", 3, ["auto"]),
    ], model_pool=[
        {"id": "m3", "providers": ["c"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
        {"id": "auto", "providers": ["d"], "enabled": True},
    ], auto_router_config=AUTO_CFG, dynamic_ranker=ranker_order)
    check("优先名单位次可读", preferred_rank("m3", "c", ordered_cfg) == 0
          and preferred_rank("auto", "d", ordered_cfg) == 2
          and preferred_rank("非优先", "d", ordered_cfg) is None)
    check("有序名单置顶最靠前的优先模型",
          po.auto_router.build_chain("ord")["chain_models"][0] == "m3")
    po.pin_key("auto-router|ord-sticky", ("auto", "d"))
    dy2 = po.auto_router.build_chain("ord-sticky")
    check("钉住后面的优先模型让位给更靠前的优先模型",
          dy2["chain_models"][0] == "m3"
          and "让位优先模型" in (dy2["routing"].get("affinity_miss") or ""), dy2)
    # 反向对照：名单第 1 已被钉住时保持粘滞，不因名单里有其他模型来回弹。
    po.pin_key("auto-router|ord-top", ("m3", "c"))
    dz2 = po.auto_router.build_chain("ord-top")
    check("钉住最靠前优先模型时保持粘滞",
          dz2["chain_models"][0] == "m3" and dz2["routing"].get("pinned_model") == "m3", dz2)
    # 反向对照：名单里更靠前的 M3/m2 都不可用，钉住的 auto 已是当前可用的最靠前
    # 优先组合，不该让位给非优先模型。
    po2 = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("d", 3, ["auto"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "auto", "providers": ["d"], "enabled": True},
    ], auto_router_config=AUTO_CFG, dynamic_ranker=ranker_order)
    po2.pin_key("auto-router|ord-absent", ("auto", "d"))
    dw = po2.auto_router.build_chain("ord-absent")
    check("更靠前优先模型不可用时钉住不失效",
          dw["chain_models"][0] == "auto"
          and "让位优先模型" not in (dw["routing"].get("affinity_miss") or ""), dw)

    # 硬门槛沉底（额度耗尽/离线/下架）的候选不算让位目标：
    # 复刻真实场景——M3 位次0 但 quota_exhausted，dsv 位次1 可用且被钉住，
    # 不该每次都误写「让位优先模型」。
    class FakeMH:
        def __init__(self, states):
            self.states = states
        def state_for(self, model, cid):
            return {"state": self.states.get((model, cid), "ok")}

    order5 = {"enabled": False,
              "preferred_models": ["m3@c", "dsv@d", "auto@d"]}
    ranker5 = DynamicRanker(order5, get_config=lambda: {"dynamic_sort": order5})

    def mk_sink_pool(states):
        p = ChannelPool([
            MemAdapter("c", 1, ["m3"]),
            MemAdapter("d", 2, ["dsv", "auto"]),
        ], model_pool=[
            {"id": "m3", "providers": ["c"], "enabled": True},
            {"id": "dsv", "providers": ["d"], "enabled": True},
            {"id": "auto", "providers": ["d"], "enabled": True},
        ], auto_router_config=AUTO_CFG, dynamic_ranker=ranker5,
            model_health=FakeMH(states))
        p.pin_key("auto-router|sink", ("dsv", "d"))
        return p

    ps = mk_sink_pool({("m3", "c"): "quota_exhausted"})
    rs = ps.auto_router.build_chain("sink")
    check("额度耗尽模型不算让位目标（不再误报）",
          rs["chain_models"][0] == "dsv"
          and "让位优先模型" not in (rs["routing"].get("affinity_miss") or ""), rs)
    pr = mk_sink_pool({("m3", "c"): "ok"})
    ru = pr.auto_router.build_chain("sink")
    check("额度恢复后靠后钉住仍让位给 M3",
          ru["chain_models"][0] == "m3"
          and "让位优先模型" in (ru["routing"].get("affinity_miss") or ""), ru)
    pn = mk_sink_pool({("m3", "c"): "ok", ("dsv", "d"): "quota_exhausted"})
    rn = pn.auto_router.build_chain("sink")
    check("钉住模型自身不可用记为不可用而非让位",
          "原钉住模型不可用" in (rn["routing"].get("affinity_miss") or ""), rn)

    app_pf = FastAPI()
    app_pf.include_router(router)
    app_pf.state.pool = pp
    app_pf.state.recent_buffer = RecentBuffer()
    rpf = TestClient(app_pf).post("/v1/chat/completions", json={
        "model": "auto-router", "messages": []})
    rec_pf = app_pf.state.recent_buffer.snapshot(1)
    check("优先置顶写进最近请求", rpf.status_code == 200
          and bool(rec_pf) and rec_pf[0].get("preferred_first") == ["m2"], rec_pf)

    # 动态排序的落选原因也要落到最近请求，否则「有图形能力却没中选」是个黑盒
    from dynamic_rank import DYNAMIC_RANKER
    pr = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
    ], auto_router_config=AUTO_CFG,
        dynamic_ranker=DYNAMIC_RANKER)
    original_cfg = DYNAMIC_RANKER._get_config
    DYNAMIC_RANKER.bind(get_config=lambda: {"dynamic_sort": {
        "enabled": True, "window_minutes": 30, "health_high": 95,
        "health_low": 70, "lead_ratio": 0.2, "rebalance_cooldown": 0,
        "observation_every": 5, "quiet_freeze": False}})
    DYNAMIC_RANKER.reset()
    app_r = FastAPI()
    app_r.include_router(router)
    app_r.state.pool = pr
    recent_r = RecentBuffer()
    app_r.state.recent_buffer = recent_r
    rr = TestClient(app_r).post("/v1/chat/completions", json={
        "model": "auto-router", "messages": []})
    rec_r = recent_r.snapshot(1)
    check("动态落选原因写进最近请求", rr.status_code == 200
          and bool(rec_r) and bool(rec_r[0].get("rank_losses")), rec_r)
    DYNAMIC_RANKER.bind(get_config=original_cfg)
    DYNAMIC_RANKER.reset()

    print("== V6 HTTP 端到端 ==")
    p5 = ChannelPool([
        MemAdapter("a", 1, ["m1"]),
        MemAdapter("b", 2, ["m2"]),
    ], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
        {"id": "m2", "providers": ["b"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    test_app = FastAPI()
    test_app.include_router(router)
    test_app.state.pool = p5
    test_app.state.recent_buffer = RecentBuffer()
    client = TestClient(test_app)
    r = client.post("/v1/chat/completions", json={"model": "auto-router", "messages": []})
    check("HTTP 200", r.status_code == 200, (r.status_code, r.text))
    check("实际模型写在响应头", r.headers.get("X-Bridge-Resolved-Model") == "m1@a",
          dict(r.headers))
    check("虚拟模型头保留", r.headers.get("X-Bridge-Virtual-Model") == "auto-router",
          dict(r.headers))
    check("上游拿到裸模型名", p5.by_id("a").last_body.get("model") == "m1",
          p5.by_id("a").last_body)
    r2 = client.post("/v1/chat/completions", json={"model": "auto-router",
                                                   "pool_channel": "b", "messages": []})
    check("虚拟模型与 pool_channel 冲突被拒",
          r2.status_code == 400 and r2.json()["error"]["type"] == "channel_conflict", r2.text)
    # V7 流式 usage：SSE 结束帧带 usage 时，最近请求与适配器统计都要记 token
    sse_bytes = b'data: {"choices":[{"delta":{"content":"o"}}]}\n\n' \
                b'data: {"usage":{"prompt_tokens":7,"completion_tokens":3},"choices":[]}\n\n' \
                b'data: [DONE]\n\n'

    class StreamAdapter(MemAdapter):
        def chat(self, body, stream):
            if stream:
                def gen():
                    yield sse_bytes[:24]   # 故意跨 chunk 切断，验证缓冲区拼接
                    yield sse_bytes[24:]
                return gen(), body.get("model"), {"prompt_tokens": 0, "completion_tokens": 0}
            return super().chat(body, stream)

    p6 = ChannelPool([StreamAdapter("a", 1, ["m1"])], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    recent6 = RecentBuffer()
    app6 = FastAPI()
    app6.include_router(router)
    app6.state.pool = p6
    app6.state.recent_buffer = recent6
    c6 = TestClient(app6)
    with c6.stream("POST", "/v1/chat/completions",
                   json={"model": "m1@a", "stream": True, "messages": []}) as sr:
        check("流式 HTTP 200", sr.status_code == 200, sr.status_code)
        sr.read()  # 必须消费完整个流，finally 里的记录才会执行
    rec = recent6.snapshot(1)
    check("流式最近请求记 prompt token", rec and rec[0].get("prompt_tokens") == 7, rec)
    check("流式最近请求记 completion token", rec and rec[0].get("completion_tokens") == 3, rec)
    st6 = p6.by_id("a").stats()
    check("流式适配器统计记 token",
          st6.get("prompt_tokens") == 7 and st6.get("completion_tokens") == 3, st6)

    # str chunk（web 适配器风格）同样能解析
    class StrStreamAdapter(StreamAdapter):
        def chat(self, body, stream):
            if stream:
                def gen():
                    yield sse_bytes.decode("utf-8")
                return gen(), body.get("model"), {"prompt_tokens": 0, "completion_tokens": 0}
            return super().chat(body, stream)

    p7 = ChannelPool([StrStreamAdapter("a", 1, ["m1"])], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    recent7 = RecentBuffer()
    app7 = FastAPI()
    app7.include_router(router)
    app7.state.pool = p7
    app7.state.recent_buffer = recent7
    with TestClient(app7).stream("POST", "/v1/chat/completions",
                                 json={"model": "m1@a", "stream": True, "messages": []}) as sr:
        sr.read()
    check("str 流 chunk 也能记 token",
          recent7.snapshot(1)[0].get("prompt_tokens") == 7, recent7.snapshot(1))

    # V8 客户端不带 stream_options 时代理主动要 usage；上游仍不发时本地估算兜底
    no_usage_sse = b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\ndata: [DONE]\n\n'

    class NoUsageStreamAdapter(StreamAdapter):
        def chat(self, body, stream):
            self.last_body = dict(body)
            if stream:
                def gen():
                    yield no_usage_sse
                return gen(), body.get("model"), {"prompt_tokens": 0, "completion_tokens": 0}
            return super().chat(body, stream)

    p8 = ChannelPool([NoUsageStreamAdapter("a", 1, ["m1"])], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    recent8 = RecentBuffer()
    app8 = FastAPI()
    app8.include_router(router)
    app8.state.pool = p8
    app8.state.recent_buffer = recent8
    with TestClient(app8).stream("POST", "/v1/chat/completions",
                                 json={"model": "m1@a", "stream": True,
                                       "messages": [{"role": "user", "content": "你好世界"}]}) as sr:
        sr.read()
    rec8 = recent8.snapshot(1)[0]
    check("无 usage 帧时本地估算 token",
          rec8.get("prompt_tokens", 0) > 0 and rec8.get("completion_tokens", 0) > 0, rec8)
    check("估算结果带标记", rec8.get("tokens_estimated") is True, rec8)
    check("代理主动向上游要 usage",
          p8.by_id("a").last_body.get("stream_options") == {"include_usage": True},
          p8.by_id("a").last_body)

    p9 = ChannelPool([NoUsageStreamAdapter("a", 1, ["m1"])], model_pool=[
        {"id": "m1", "providers": ["a"], "enabled": True},
    ], auto_router_config=AUTO_CFG)
    app9 = FastAPI()
    app9.include_router(router)
    app9.state.pool = p9
    app9.state.recent_buffer = RecentBuffer()
    with TestClient(app9).stream("POST", "/v1/chat/completions",
                                 json={"model": "m1@a", "stream": True, "messages": [],
                                       "stream_options": {"include_usage": False}}) as sr:
        sr.read()
    check("客户端显式设置 stream_options 不被覆盖",
          p9.by_id("a").last_body.get("stream_options") == {"include_usage": False},
          p9.by_id("a").last_body)

    r3 = client.post("/v1/chat/completions", json={"model": "m1@a", "messages": []})
    check("真实模型照常可用", r3.status_code == 200, r3.text)
    check("真实模型不被虚拟路由接管", p5.by_id("a").last_body.get("model") == "m1",
          p5.by_id("a").last_body)

    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
