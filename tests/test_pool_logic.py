"""
池子核心逻辑回归测试（无真实上游，纯内存）

场景覆盖：
  S1 失败降级：auto 恢复主通道失败 -> 切下一优先级通道
  S2 熔断生效：连续失败达到阈值 -> 通道 open，不再进入队列
  S3 4xx 不熔断不切换：请求问题直接回客户端
  S4 风控熔断降级：RISK_COOLDOWN 计熔断并切换
  S5 全部熔断 -> 无可用通道
  S6 冷却后半开恢复：open 到期 -> half_open 放行探针 -> 成功恢复 closed
  S7 指定通道（pool_channel）：绕过熔断直连
  S8 会话亲和：同 key 短窗口钉在首次成功通道；故障时放手
  S9 模型 id 消歧：parse_model_ref / 聚合展示 / @cid 强制路由

运行：C:/Python314/python.exe tests/test_pool_logic.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from base import Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED, RISK_COOLDOWN, SOFT_ERROR
from pool import ChannelPool
from common import affinity_key, parse_model_ref, MODEL_CID_SEP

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
    """可控失败/延迟的假通道。"""

    def __init__(self, cid, priority, fail_kind=None, fail_times=0, model_ok=True,
                 models=None):
        super().__init__(cid, "fake-" + cid, priority)
        self.fail_kind = fail_kind
        self.fail_times = fail_times
        self.model_ok = model_ok
        self.models = models
        self.calls = 0

    def supports_model(self, model):
        if self.models is not None and model:
            return any(m["id"] == model for m in self.models)
        return self.model_ok if model else True

    def list_models(self):
        if self.models is not None:
            return list(self.models)
        return [{"id": "m1", "owned_by": "fake"}] if self.model_ok else []

    def health(self):
        return {"ok": True, "detail": ""}

    def chat(self, body, stream):
        self.calls += 1
        if self.fail_kind and self.calls <= self.fail_times:
            raise UpstreamError(self.fail_kind, "upstream failed %d" % self.calls)
        return {"choices": [{"message": {"content": "ok"}}]}, "m1", {"prompt_tokens": 1, "completion_tokens": 1}


def run_chain(pool, body, tasks=None):
    """模拟路由层在链上的执行（对照 app/routes.py 的实现，含 4xx 短路）。"""
    on_task = tasks or (lambda ad: None)
    for ad in pool.build_chain(body, client_ip="127.0.0.1")["chain"]:
        on_task(ad)
        try:
            r, model, usage = ad.chat(body, stream=False)
            pool.record_success(ad)
            return ("ok", r["choices"][0]["message"]["content"], ad.cid)
        except UpstreamError as exc:
            should_switch = pool.record_failure(ad, exc)
            if not should_switch:
                # 4xx：request 本身问题，切通道无意义（对照 routes.py 不切直接回）
                return ("rejected", exc.message, ad.cid)
    return ("fail", None, None)


def main():
    print("== S1 失败降级 ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_UNAVAILABLE, fail_times=1),
                     FakeAdapter("b", 2)], fail_threshold=3, cooldown=60)
    status, content, cid = run_chain(p, {"model": "m1"})
    check("优先级1失败后切到优先级2", status == "ok" and cid == "b", (status, cid))

    print("== S2 熔断生效 ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_UNAVAILABLE, fail_times=99),
                     FakeAdapter("b", 2)], fail_threshold=3, cooldown=60)
    for i in range(3):
        run_chain(p, {"model": "m1"})
    s = p.snapshot()["adapters"][0]
    check("3次失败后 a 打开", s["breaker"]["state"] == "open", s["breaker"])
    chain_a = p.build_chain({"model": "m1"}, client_ip="127.0.0.2")["chain"]
    check("开放后 a 不再出现在队列", all(a.cid != "a" for a in chain_a), [a.cid for a in chain_a])

    print("== S3 4xx 不熔断不切换 ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_REJECTED, fail_times=99),
                     FakeAdapter("b", 2)], fail_threshold=3, cooldown=60)
    status, content, cid = run_chain(p, {"model": "m1"})
    s = p.snapshot()["adapters"][0]
    s_b = p.snapshot()["adapters"][1]
    check("4xx 不切换", status == "rejected" and s_b["breaker"]["fails"] == 0, (status, cid))
    check("4xx 不熔断", s["breaker"]["state"] == "closed" and s["breaker"]["fails"] == 0, s["breaker"])

    print("== S4 风控熔断降级 ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=RISK_COOLDOWN, fail_times=99),
                     FakeAdapter("b", 2)], fail_threshold=3, cooldown=60)
    status, content, cid = run_chain(p, {"model": "m1"})
    s = p.snapshot()["adapters"][0]
    check("风控后切到优先级2", cid == "b", cid)
    check("风控计熔断", s["breaker"]["fails"] == 1, s["breaker"])

    print("== S5 全部熔断 ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_UNAVAILABLE, fail_times=99),
                     FakeAdapter("b", 2, fail_kind=UPSTREAM_UNAVAILABLE, fail_times=99)],
                    fail_threshold=2, cooldown=60)
    for i in range(2):
        run_chain(p, {"model": "m1"}, tasks=lambda ad: None)
    d = p.build_chain({"model": "m1"}, client_ip="127.0.0.3")
    check("全部 open 后无可用通道", not d["ok"] and d["error_type"] == "no_available_channel", d)

    print("== S6 冷却后半开恢复 ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_UNAVAILABLE, fail_times=2),
                     FakeAdapter("b", 2)], fail_threshold=2, cooldown=5)
    resp = {"ok": False}
    for i in range(2):
        # 用不同 client_ip 避免会话亲和干扰（前两次 b 成功会把 key pin 到 b）
        chain = p.build_chain({"model": "m1"}, client_ip="ip%d" % i)["chain"]
        for ad in chain:
            try:
                r, m, u = ad.chat({"model": "m1"}, stream=False)
                p.record_success(ad)
                resp = {"ok": True, "cid": ad.cid}
                break
            except UpstreamError as exc:
                if not p.record_failure(ad, exc):
                    resp = {"ok": False, "cid": ad.cid, "rejected": True}
                    break
    s = p.snapshot()["adapters"][0]
    check("a 熔断打开", s["breaker"]["state"] == "open", s["breaker"])
    time.sleep(5.5)
    chain = p.build_chain({"model": "m1"}, client_ip="ip-halfopen")["chain"]
    status, cid = "fail", None
    for ad in chain:
        try:
            r, m, u = ad.chat({"model": "m1"}, stream=False)
            p.record_success(ad)
            status, cid = "ok", ad.cid
            break
        except UpstreamError as exc:
            p.record_failure(ad, exc)
    s = p.snapshot()["adapters"][0]
    check("冷却后恢复成功", status == "ok" and cid == "a", (status, cid))
    check("恢复后 closed", s["breaker"]["state"] == "closed", s["breaker"])

    print("== S10 列候选不抢半开探针（熔断死循环回归） ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_UNAVAILABLE, fail_times=1)],
                    fail_threshold=1, cooldown=5)
    run_chain(p, {"model": "m1"})  # a 失败一次 -> open
    check("先进入 open", p._breakers["a"].snapshot()["state"] == "open",
          p._breakers["a"].snapshot())
    # 直接把冷却截止拨到过去，省去真实等待（cooldown 下限 5s）
    with p._breakers["a"].lock:
        p._breakers["a"].open_until = time.time() - 1
    # 快照只读也应把到期 OPEN 翻成 HALF_OPEN，页面不再永远显示「熔断中」
    check("快照翻半开", p._breakers["a"].snapshot()["state"] == "half_open",
          p._breakers["a"].snapshot())
    # 连列 5 次候选都不消耗探针名额（旧实现用 allow()，这里就抢光了）
    for _ in range(5):
        d = p.build_chain({"model": "m1"}, client_ip="ip-peek")
        check("半开通道进链", d["ok"] and any(a.cid == "a" for a in d["chain"]), d)
    check("列候选后探针未消耗", p._breakers["a"].probes == 0,
          p._breakers["a"].probes)
    check("真请求消耗探针", p.breaker_allow("a") is True, p._breakers["a"].snapshot())
    check("探针名额已用尽", p.breaker_allow("a") is False, p._breakers["a"].snapshot())

    print("== S7 指定通道绕过熔断 ==")
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_UNAVAILABLE, fail_times=99),
                     FakeAdapter("b", 2)], fail_threshold=1, cooldown=60)
    for i in range(1):
        run_chain(p, {"model": "m1"})
    s = p.snapshot()["adapters"][0]
    check("a 已熔断", s["breaker"]["state"] == "open", s["breaker"])
    # 直接调用 build_chain + 手动执行（模拟路由层 forced 分支）
    d = p.build_chain({"model": "m1", "pool_channel": "a"}, client_ip="127.0.0.4")
    check("指定通道出现", d["ok"] and d["chain"][0].cid == "a" and d.get("forced"), d)

    print("== S8 会话亲和 ==")
    p = ChannelPool([FakeAdapter("a", 1), FakeAdapter("b", 2)], fail_threshold=3, cooldown=60)
    key = affinity_key("127.0.0.1", "m1")
    d1 = p.build_chain({"model": "m1"}, client_ip="127.0.0.1")
    check("首个请求走优先级1", d1["chain"][0].cid == "a", d1)
    # 成功一次后 pin
    r, m, u = p.adapters[0].chat({"model": "m1"}, stream=False)
    p.record_success(p.adapters[0])
    p.pin_key(key, p.adapters[0].cid)
    d2 = p.build_chain({"model": "m1"}, client_ip="127.0.0.1")
    check("亲和命中钉在 a", d2["chain"][0].cid == "a", d2)
    # 标记 a 失败（模拟故障）后应放手
    p.record_failure(p.adapters[0], UpstreamError(UPSTREAM_UNAVAILABLE, "x"))
    p.is_open(p.adapters[0].cid)
    d3 = p.build_chain({"model": "m1"}, client_ip="127.0.0.1")
    check("故障后放手", all(a.cid != "a" or not p.is_open(a.cid) for a in d3["chain"]), d3)

    print("== S9 模型 id 消歧 ==")
    # 解析函数
    check("解析 model@cid", parse_model_ref("deepseek-chat@official") ==
          ("deepseek-chat", "official"))
    check("解析裸模型名", parse_model_ref("deepseek-chat") == ("deepseek-chat", None))
    check("解析空/异常形式", parse_model_ref("@x") == ("@x", None) and
          parse_model_ref("") == ("", None))
    check("只切最后一个 @", parse_model_ref("a@b@c") == ("a@b", "c"))

    # 聚合展示：同 id 多通道 -> 裸 id + 每个通道一个 @cid 变体
    from routes import aggregate_models
    p2 = ChannelPool([
        FakeAdapter("web", 1, models=[{"id": "deepseek-chat", "owned_by": "deepseek"}]),
        FakeAdapter("official", 2, models=[{"id": "deepseek-chat", "owned_by": "deepseek"}]),
        FakeAdapter("mw", 3, models=[{"id": "auto", "owned_by": "mobilework"}]),
    ])
    ids = [m["id"] for m in aggregate_models(p2)]
    check("裸 id 保留", "deepseek-chat" in ids, ids)
    check("多通道生成 @cid 变体",
          "deepseek-chat@web" in ids and "deepseek-chat@official" in ids, ids)
    check("单通道不生成变体", "auto@mw" not in ids and "auto" in ids, ids)
    check("变体标注通道",
          all(m.get("channel") == "web" for m in aggregate_models(p2)
              if m["id"] == "deepseek-chat@web"))

    # @cid 强制路由：注入 pool_channel 后走 forced 分支，支持模型过滤仍生效
    d4 = p2.build_chain({"model": "deepseek-chat", "pool_channel": "official"},
                        client_ip="127.0.0.9")
    check("@cid 强制路由到达指定通道",
          d4["ok"] and d4["chain"][0].cid == "official" and d4.get("forced"), d4)
    # 亲和键隔离：@cid 请求与裸模型用不同 key，不互相污染
    k_bare = affinity_key("127.0.0.9", "deepseek-chat")
    k_suffixed = affinity_key("127.0.0.9", "deepseek-chat@official")
    check("@cid 亲和键与裸模型隔离", k_bare != k_suffixed)

    print("== S10 资源池顺序 ==")
    p3 = ChannelPool([
        FakeAdapter("web", 1, models=[{"id": "deepseek-chat", "owned_by": "web"}]),
        FakeAdapter("official", 2, models=[{"id": "deepseek-chat", "owned_by": "official"}]),
        FakeAdapter("mw", 3, models=[{"id": "auto", "owned_by": "mw"}]),
    ], model_pool=[
        {"id": "auto", "providers": ["mw"], "enabled": True},
        {"id": "deepseek-chat", "providers": ["official", "web"], "enabled": True},
    ])
    d6 = p3.build_chain({"model": "deepseek-chat"}, client_ip="127.0.0.21")
    check("资源池决定路由首选", d6["ok"] and d6["chain"][0].cid == "official", d6)
    ids3 = [m["id"] for m in aggregate_models(p3)]
    # 模型身份 = 名称@供应商；同名的 official/web 各是独立模型，不再有裸 id
    check("资源池决定展示顺序", ids3[0] == "auto@mw" and ids3[1] == "deepseek-chat@official", ids3)
    check("资源池决定提供者顺序",
          [m["channel"] for m in aggregate_models(p3)] == ["mw", "official", "web"], ids3)
    # 白名单：池外模型不在 /v1/models 出现（老配置 model_pool 为空时才列全部）
    check("资源池是白名单，池外模型不展示",
          ids3 == ["auto@mw", "deepseek-chat@official", "deepseek-chat@web"], ids3)
    p5 = ChannelPool([
        FakeAdapter("web", 1, models=[{"id": "deepseek-chat"}]),
        FakeAdapter("mw", 2, models=[{"id": "auto"}]),
    ], model_pool=[{"id": "deepseek-chat", "providers": ["web"], "enabled": True}])
    ids_p5 = [m["id"] for m in aggregate_models(p5)]
    check("只展示池内登记的模型", ids_p5 == ["deepseek-chat@web"], ids_p5)
    p6 = ChannelPool([
        FakeAdapter("web", 1, models=[{"id": "deepseek-chat"}, {"id": "deepseek-reasoner"}]),
    ])
    ids_p6 = [m["id"] for m in aggregate_models(p6)]
    check("未配置资源池时展示全部（兼容）", len(ids_p6) == 2, ids_p6)
    # 停用的资源池条目不参与排序，回落到通道优先级
    p4 = ChannelPool([
        FakeAdapter("web", 1, models=[{"id": "deepseek-chat", "owned_by": "web"}]),
        FakeAdapter("official", 2, models=[{"id": "deepseek-chat", "owned_by": "official"}]),
    ], model_pool=[{"id": "deepseek-chat", "providers": ["official", "web"],
                    "enabled": False}])
    d7 = p4.build_chain({"model": "deepseek-chat"}, client_ip="127.0.0.22")
    check("停用条目回落到通道优先级", d7["ok"] and d7["chain"][0].cid == "web", d7)
    # 池内登记但适配器未上报的模型（如上游清单变化）仍要展示
    p7 = ChannelPool([
        FakeAdapter("official", 1, models=[{"id": "deepseek-chat"}]),
    ], model_pool=[{"id": "deepseek-flash", "providers": ["official"], "enabled": True}])
    ids_p7 = [m["id"] for m in aggregate_models(p7)]
    check("池内新模型适配器未上报也展示", ids_p7 == ["deepseek-flash@official"], ids_p7)
    # 每条模型都标明实际来源供应商
    chans = [(m["id"], m.get("channel")) for m in aggregate_models(p7)]
    check("模型条目标明来源供应商", chans == [("deepseek-flash@official", "official")], chans)
    # 资源池严格白名单：池内未登记的模型没有任何可用通道
    check("池外模型不可用", not p3.available("nonexistent"), p3.available("nonexistent"))
    check("池内模型限定在登记供应商",
          sorted(a.cid for a in p3.available("deepseek-chat")) == ["official", "web"],
          [a.cid for a in p3.available("deepseek-chat")])
    # providers 为空的条目 = 没有任何可用供应商：
    # 必须同时从 /v1/models 白名单消失（否则"列得出却打不通"）且无可用通道。
    p8 = ChannelPool([
        FakeAdapter("web", 1, models=[{"id": "deepseek-chat"}]),
    ], model_pool=[{"id": "deepseek-chat", "providers": [], "enabled": True}])
    ids_p8 = [m["id"] for m in aggregate_models(p8)]
    check("空供应商条目不进白名单", ids_p8 == [], ids_p8)
    check("空供应商条目无可用通道", not p8.available("deepseek-chat"), p8.available("deepseek-chat"))

    print("== S11 半开探针在非熔断失败后归还（2026-12-22 MiniMax-M4 卡半开） ==")
    # 场景：HALF_OPEN 仅放行 1 个探针；探针请求收到的是「请求自身问题」4xx
    # （UPSTREAM_REJECTED）→ 不该记熔断，也不该把唯一名额占死，否则通道永久卡在
    # HALF_OPEN：选路一直显示「熔断中」，再也没有请求能来探活恢复。
    p = ChannelPool([FakeAdapter("a", 1, fail_kind=UPSTREAM_REJECTED, fail_times=99)],
                    fail_threshold=1, cooldown=5)
    run_chain(p, {"model": "m1"})  # 先让 a 失败一次？REJECTED 不计熔断，手动建开态
    p._breakers["a"].record_failure()  # 直接推到 open
    check("S11 进入 open", p._breakers["a"].snapshot()["state"] == "open")
    with p._breakers["a"].lock:
        p._breakers["a"].open_until = time.time() - 1
    check("S11 冷却到期翻 half_open",
          p._breakers["a"].snapshot()["state"] == "half_open")
    check("S11 探针名额可用", p.breaker_allow("a") is True)
    check("S11 名额已占满", p.breaker_allow("a") is False)
    # 模拟这次探针请求失败是 4xx：pool.record_failure 判定不计熔断
    should_switch = p.record_failure(p.adapters[0], UpstreamError(UPSTREAM_REJECTED, "bad param", status=400))
    check("S11 4xx 不切通道", should_switch is False, should_switch)
    check("S11 探针归还后名额可用（不卡半开）", p.breaker_allow("a") is True,
          p._breakers["a"].snapshot())
    # 反向对照：真上游故障（计熔断）不归还、直接回 open 或保持占额
    p2 = ChannelPool([FakeAdapter("a", 1)], fail_threshold=1, cooldown=5)
    p2._breakers["a"].record_failure()
    with p2._breakers["a"].lock:
        p2._breakers["a"].open_until = time.time() - 1
    check("S11b 探针消耗", p2.breaker_allow("a") is True)
    p2.record_failure(p2.adapters[0], UpstreamError(UPSTREAM_UNAVAILABLE, "boom"))
    check("S11b 上游故障重开 open",
          p2._breakers["a"].snapshot()["state"] == "open", p2._breakers["a"].snapshot())
    # 页面/请求历史文案：half_open 被占名额说「半开探测中」，open 才说「熔断中」
    p3 = ChannelPool([FakeAdapter("a", 1)], fail_threshold=1, cooldown=5,
                     model_pool=[{"id": "m1", "providers": ["a"], "enabled": True}],
                     auto_router_config={"enabled": True, "id": "auto-router",
                                         "strategy": "priority", "candidates": []})
    p3._breakers["a"].record_failure()
    reason_open = p3.auto_router._breaker_skip_reason("a")
    with p3._breakers["a"].lock:
        p3._breakers["a"].open_until = time.time() - 1
    p3.auto_router._breaker_peek("a")  # 触发翻半开（只读）
    p3.breaker_allow("a")  # 占掉唯一探针
    reason_half = p3.auto_router._breaker_skip_reason("a")
    check("S11c open 文案=熔断中", reason_open == "熔断中", reason_open)
    check("S11c 半开占额文案=半开探测中", reason_half == "半开探测中", reason_half)

    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
