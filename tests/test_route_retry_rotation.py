"""
上游不可用：同通道重试 + 轮换回退 + 最终才报错 回归测试

背景（2026-12-17）：Trae 遇 `deepseek-v4.1-flash@zhanlu` 上游 5xx
（M01C005 backend response timeout）一次就中断报 4028。要求：
  1) 上游不可用（超时/5xx/连接失败）至少再同通道重试一次；
  2) 第二次成功则对话正常继续；
  3) 第二次仍失败则按轮换规则换下一个模型继续试，有可用模型对话继续；
  4) 全部候选最终失败才把错误返回客户端。

覆盖：
  P1 _CandidatePlanner：初始链 → 重试额度 → 懒加载轮换回退、去重
  R1 首次 5xx 后同通道重试成功：仅 1 次 record_failure，返回 200
  R2 两次 5xx 后轮换到资源池下一个模型成功：fallback_from=首选、resolved 正确
  R3 全部候选失败：502 all_upstreams_failed，attempted 完整
  R4 4xx UPSTREAM_REJECTED 不重试不轮换，直接 400
  R5 same_channel_retries=0 关闭重试（只试一次/候选）
  R6 no_breaker 瞬态超时：不重试、不计熔断、记 transient 并换候选
  R7 @cid 强制通道失败后仍可回退到可用模型
  R8 虚拟 auto-router 不重复回退（失败即 502；链已含全部候选）
  R9 流式：慢路径先 200 + : ping 保活，重试/回退后无缝续流
  R10 流式慢路径全失败：流内 error 帧 + [DONE]
  A1 zhanlu 适配器解析扁平 errorMessage/errorCode
  C1 config_editor same_channel_retries 默认/范围/上限

运行：C:/Python314/python.exe tests/test_route_retry_rotation.py
"""
import os
import sys
import time
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app", "adapters"))

_fake_app = types.ModuleType("app")
_fake_app.API_KEYS = set()
_fake_app.REQUIRE_KEY = False
sys.modules.setdefault("app", _fake_app)

from base import (Adapter, UpstreamError, UPSTREAM_UNAVAILABLE,  # noqa: E402
                  UPSTREAM_REJECTED)
from common import RecentBuffer  # noqa: E402
from config_editor import validate_config  # noqa: E402
from pool import ChannelPool  # noqa: E402
from routes import router  # noqa: E402
import routes as R  # noqa: E402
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


AUTO_CFG = {"enabled": True, "id": "auto-router", "strategy": "priority",
            "rotation_scope": "client", "candidates": []}


class ScriptAdapter(Adapter):
    """按调用序号抛预设错误/返回成功的假通道。"""

    def __init__(self, cid, priority, models, script=None, delay=0.0):
        super().__init__(cid, "script-" + cid, priority)
        self.models = list(models)
        self.script = list(script or [])
        self.delay = delay
        self.calls = 0
        self.bodies = []

    def supports_model(self, model):
        return model in self.models

    def list_models(self):
        return [{"id": m, "owned_by": self.cid} for m in self.models]

    def health(self):
        return {"ok": True, "detail": ""}

    def chat(self, body, stream):
        self.calls += 1
        self.bodies.append(dict(body))
        if self.delay:
            time.sleep(self.delay)
        step = self.script.pop(0) if self.script else "ok"
        if isinstance(step, Exception):
            raise step
        if step == "ok":
            if stream:
                def gen():
                    yield ('data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'
                           ).encode("utf-8")
                    yield b'data: {"usage":{"prompt_tokens":2,"completion_tokens":1},"choices":[]}\n\n'
                    yield b"data: [DONE]\n\n"
                return gen(), body.get("model"), {"prompt_tokens": 0, "completion_tokens": 0}
            return ({"choices": [{"message": {"content": "ok"}}],
                     "model": body.get("model")},
                    body.get("model"), {"prompt_tokens": 1, "completion_tokens": 1})
        raise AssertionError("script exhausted: %r" % (step,))


def mk_pool(adapters, retries=1, fail_threshold=3, cooldown=300, models=None):
    return ChannelPool(
        adapters,
        model_pool=models if models is not None else [
            {"id": m, "providers": [a.cid], "enabled": True}
            for a in adapters for m in a.models
        ],
        auto_router_config=AUTO_CFG,
        fail_threshold=fail_threshold, cooldown=cooldown,
        same_channel_retries=retries,
    )


def mk_app(pool):
    app = FastAPI()
    app.include_router(router)
    app.state.pool = pool
    app.state.recent_buffer = RecentBuffer()
    return app


def up(msg="upstream boom"):
    return UpstreamError(UPSTREAM_UNAVAILABLE, msg)


def rejected(msg="bad request 400"):
    return UpstreamError(UPSTREAM_REJECTED, msg, status=400)


def test_planner():
    print("== P1 _CandidatePlanner ==")
    a = ScriptAdapter("a", 1, ["m1"])
    b = ScriptAdapter("b", 2, ["m2"])
    pool = mk_pool([a, b], retries=2)
    chain_res = pool.build_chain({"model": "m1"}, client_ip="1.1.1.1")
    planner = R._CandidatePlanner(
        pool, chain_res["chain"], chain_res.get("chain_models") or ["m1"], "m1",
        is_virtual=False, client_ip="1.1.1.1", body={"model": "m1"})
    check("P1 默认重试额度来自 pool.same_channel_retries",
          planner.retry_limit == 2, planner.retry_limit)
    cands = list(planner)
    check("P1 初始链候选在前", [c["adapter"].cid for c in cands[:1]] == ["a"], cands)
    check("P1 懒加载轮换回退补入其它模型",
          any(c.get("fallback") and c["model"] == "m2" for c in cands), cands)
    pairs = [(c["model"], c["adapter"].cid) for c in cands]
    check("P1 候选不重复", len(pairs) == len(set(pairs)), pairs)

    pv = R._CandidatePlanner(pool, [a], None, "auto-router", is_virtual=True,
                             client_ip="1.1.1.1", body={})
    check("P1 虚拟模型不回退", list(pv) == [{"model": "auto-router",
                                             "adapter": a, "fallback": False}])


def test_retry_ok():
    print("== R1 同通道重试成功 ==")
    a = ScriptAdapter("a", 1, ["m1"], script=[up("first 502"), "ok"])
    pool = mk_pool([a], retries=1, fail_threshold=3)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "m1@a", "messages": []})
    check("R1 第二次成功返回 200", r.status_code == 200, (r.status_code, r.text[:200]))
    check("R1 同通道调用了 2 次", a.calls == 2, a.calls)
    br = pool._breakers["a"].snapshot()
    check("R1 只按最终候选失败计 1 次熔断（重试成功则 0）",
          br["fails"] == 0 and br["state"] == "closed", br)
    check("R1 统计 ok=1 fail=1", a.stats()["ok"] == 1 and a.stats()["fail"] == 1,
          a.stats())
    rec = app.state.recent_buffer.snapshot(1)
    check("R1 最近请求记成功", bool(rec) and rec[0]["ok"] is True, rec)


def test_rotation():
    print("== R2 两次失败后轮换模型成功 ==")
    a = ScriptAdapter("a", 1, ["m1"], script=[up("1"), up("2")])
    b = ScriptAdapter("b", 2, ["m2"], script=["ok"])
    pool = mk_pool([a, b], retries=1, fail_threshold=3)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "m1@a", "messages": []})
    check("R2 轮换到下一模型返回 200", r.status_code == 200, (r.status_code, r.text[:200]))
    check("R2 a 试了 2 次（1 重试）", a.calls == 2, a.calls)
    check("R2 b 试了 1 次", b.calls == 1, b.calls)
    check("R2 b 收到自己的模型名", b.bodies and b.bodies[-1].get("model") == "m2",
          b.bodies)
    check("R2 响应头标明落点", r.headers.get("X-Bridge-Resolved-Model") == "m2@b",
          dict(r.headers))
    check("R2 X-Bridge-Source=b", r.headers.get("X-Bridge-Source") == "b",
          dict(r.headers))
    check("R2 最终候选失败计 1 次熔断", pool._breakers["a"].snapshot()["fails"] == 1,
          pool._breakers["a"].snapshot())
    rec = app.state.recent_buffer.snapshot(1)
    check("R2 最近请求 resolved 与 fallback_from",
          bool(rec) and rec[0]["resolved"] == "m2@b"
          and rec[0]["source"] == "b" and rec[0].get("fallback_from") == "a", rec)


def test_all_failed():
    print("== R3 全部候选失败 ==")
    a = ScriptAdapter("a", 1, ["m1"], script=[up("m1-1"), up("m1-2")])
    b = ScriptAdapter("b", 2, ["m2"], script=[up("m2-1"), up("m2-2")])
    pool = mk_pool([a, b], retries=1, fail_threshold=5)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "m1@a", "messages": []})
    check("R3 全部失败返回 502", r.status_code == 502, (r.status_code, r.text[:200]))
    err = r.json()["error"]
    check("R3 error type all_upstreams_failed",
          err["type"] == "all_upstreams_failed", err)
    check("R3 attempted 含两个通道", err.get("attempted") == ["a", "b"],
          err.get("attempted"))
    check("R3 每个候选试了 2 次", a.calls == 2 and b.calls == 2,
          (a.calls, b.calls))
    check("R3 每候选只计 1 次熔断",
          pool._breakers["a"].snapshot()["fails"] == 1
          and pool._breakers["b"].snapshot()["fails"] == 1,
          (pool._breakers["a"].snapshot(), pool._breakers["b"].snapshot()))


def test_reject():
    print("== R4 4xx 请求问题 ==")
    a = ScriptAdapter("a", 1, ["m1"], script=[rejected("bad req")])
    b = ScriptAdapter("b", 2, ["m2"], script=["ok"])
    pool = mk_pool([a, b], retries=3, fail_threshold=3)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "m1@a", "messages": []})
    check("R4 4xx 直接 400", r.status_code == 400, (r.status_code, r.text[:200]))
    check("R4 不重试", a.calls == 1, a.calls)
    check("R4 不轮换", b.calls == 0, b.calls)
    check("R4 不计熔断", pool._breakers["a"].snapshot()["fails"] == 0,
          pool._breakers["a"].snapshot())


def test_retries_zero():
    print("== R5 same_channel_retries=0 ==")
    a = ScriptAdapter("a", 1, ["m1"], script=[up("x"), "ok"])
    b = ScriptAdapter("b", 2, ["m2"], script=["ok"])
    pool = mk_pool([a, b], retries=0, fail_threshold=5)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "m1@a", "messages": []})
    check("R5 关闭重试后直接轮换到 b", r.status_code == 200
          and a.calls == 1 and b.calls == 1, (r.status_code, a.calls, b.calls))
    check("R5 落点 b", r.headers.get("X-Bridge-Resolved-Model") == "m2@b",
          dict(r.headers))


def test_no_breaker():
    print("== R6 瞬态超时 no_breaker ==")
    a = ScriptAdapter("a", 1, ["m1"],
                      script=[UpstreamError(UPSTREAM_UNAVAILABLE, "timeout",
                                            no_breaker=True)])
    b = ScriptAdapter("b", 2, ["m2"], script=["ok"])
    pool = mk_pool([a, b], retries=2, fail_threshold=1)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "m1@a", "messages": []})
    check("R6 瞬态超时不重试直接换通道", r.status_code == 200
          and a.calls == 1 and b.calls == 1, (a.calls, b.calls))
    check("R6 瞬态不计熔断", pool._breakers["a"].snapshot()["fails"] == 0,
          pool._breakers["a"].snapshot())


def test_cid_fallback():
    print("== R7 @cid 强制通道失败后可回退 ==")
    a = ScriptAdapter("a", 1, ["m1"], script=[up("1"), up("2")])
    b = ScriptAdapter("b", 2, ["m2"], script=["ok"])
    pool = mk_pool([a, b], retries=1, fail_threshold=5)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "m1@a", "messages": []})
    check("R7 强制通道耗尽后回退其它模型", r.status_code == 200
          and a.calls == 2 and b.calls == 1, (r.status_code, a.calls, b.calls))
    check("R7 回退候选去掉 pool_channel", b.bodies
          and "pool_channel" not in b.bodies[-1], b.bodies)


def test_virtual_no_double_fallback():
    print("== R8 虚拟 auto 不重复回退 ==")
    a = ScriptAdapter("a", 1, ["m1"], script=[up("1"), up("2")])
    b = ScriptAdapter("b", 2, ["m2"], script=[up("3"), up("4")])
    pool = mk_pool([a, b], retries=1, fail_threshold=5)
    app = mk_app(pool)
    r = TestClient(app).post("/v1/chat/completions",
                             json={"model": "auto-router", "messages": []})
    check("R8 虚拟模型全失败返回 502", r.status_code == 502,
          (r.status_code, r.text[:200]))
    check("R8 每个候选中重试 1 次（不因虚拟再回退一轮）",
          a.calls == 2 and b.calls == 2, (a.calls, b.calls))
    check("R8 attempted 两个通道", r.json()["error"].get("attempted") == ["a", "b"],
          r.json()["error"])


def test_stream_slow_path():
    print("== R9/R10 流式慢路径保活 + 重试/回退 ==")
    old_grace = R.STREAM_ACQUIRE_GRACE
    old_hb = R.ZHANLU_HEARTBEAT_INTERVAL
    R.STREAM_ACQUIRE_GRACE = 0.15
    R.ZHANLU_HEARTBEAT_INTERVAL = 0.2
    try:
        a = ScriptAdapter("a", 1, ["m1"], script=[up("1"), up("2")], delay=0.35)
        b = ScriptAdapter("b", 2, ["m2"], script=["ok"], delay=0.3)
        pool = mk_pool([a, b], retries=1, fail_threshold=5)
        app = mk_app(pool)
        with TestClient(app).stream("POST", "/v1/chat/completions",
                                    json={"model": "m1@a", "stream": True,
                                          "messages": []}) as sr:
            body = sr.read()
            check("R9 慢路径返回 200", sr.status_code == 200, sr.status_code)
        check("R9 等待期发 : ping 保活", b": ping" in body, body[:200])
        check("R9 慢路径首帧即 : ping（不等一个心跳间隔）",
              body.startswith(b": ping"), body[:60])
        text = body.decode("utf-8", "replace")
        check("R9 重试 + 轮换后仍输出正文", '"content"' in text and "hi" in text,
              text[-300:])
        check("R9 a 试 2 次 b 试 1 次", a.calls == 2 and b.calls == 1,
              (a.calls, b.calls))
        check("R9 流结尾无 error 帧", '"error"' not in text, text[-300:])

        a2 = ScriptAdapter("a", 1, ["m1"], script=[up("1"), up("2")], delay=0.35)
        b2 = ScriptAdapter("b", 2, ["m2"], script=[up("3"), up("4")], delay=0.3)
        pool2 = mk_pool([a2, b2], retries=1, fail_threshold=5)
        app2 = mk_app(pool2)
        with TestClient(app2).stream("POST", "/v1/chat/completions",
                                     json={"model": "m1@a", "stream": True,
                                           "messages": []}) as sr2:
            body2 = sr2.read()
            check("R10 全失败仍是 200（流已开始）", sr2.status_code == 200,
                  sr2.status_code)
        text2 = body2.decode("utf-8", "replace")
        check("R10 流内 error 帧", '"error"' in text2 and "all_upstreams_failed" in text2,
              text2[-400:])
        check("R10 以 [DONE] 收尾", text2.strip().endswith("[DONE]"), text2[-80:])
    finally:
        R.STREAM_ACQUIRE_GRACE = old_grace
        R.ZHANLU_HEARTBEAT_INTERVAL = old_hb


def test_adapter_flat_error():
    print("== A1 直连扁平 errorMessage/errorCode ==")
    from zhanlu import _error_message
    check("A1 嵌套 error.message 优先",
          _error_message({"error": {"message": "bad"}}) == "bad")
    check("A1 扁平 errorMessage 带 errorCode",
          _error_message({"errorMessage": "backend  response timeout",
                          "errorCode": "M01C005", "state": "EXCEPTION"})
          == "上游错误 M01C005：backend  response timeout",
          _error_message({"errorMessage": "backend  response timeout",
                          "errorCode": "M01C005"}))
    check("A1 无 message 兜底字符串", _error_message({}).startswith("{"))


def test_retry_skip_auth_status():
    print("== R11 401/403/429 不在同通道重试 ==")
    for status in (401, 403, 429):
        a = ScriptAdapter("a", 1, ["m1"],
                          script=[UpstreamError(UPSTREAM_UNAVAILABLE, "auth %d" % status,
                                                status=status)])
        b = ScriptAdapter("b", 2, ["m2"], script=["ok"])
        pool = mk_pool([a, b], retries=2, fail_threshold=5)
        app = mk_app(pool)
        r = TestClient(app).post("/v1/chat/completions",
                                 json={"model": "m1@a", "messages": []})
        check("R11 %d 不重试直接轮换到 b" % status,
              r.status_code == 200 and a.calls == 1 and b.calls == 1,
              (r.status_code, a.calls, b.calls))


def test_upstream_error_text():
    print("== A2 公共错误文本解析（official 等非 zhanlu 通道）==")
    from base import upstream_error_message, upstream_error_text
    check("A2 official 扁平 errorMessage 不再显示 dict",
          upstream_error_message({"errorMessage": "backend  response timeout",
                                  "errorCode": "M01C005"})
          == "上游错误 M01C005：backend  response timeout",
          upstream_error_message({"errorMessage": "backend  response timeout",
                                  "errorCode": "M01C005"}))
    check("A2 嵌套 error.message 优先",
          upstream_error_message({"error": {"message": "bad request"}}) == "bad request")
    check("A2 原始字节 JSON 也解析",
          upstream_error_text(b'{"errorMessage":"timeout","errorCode":"M01C005"}')
          == "上游错误 M01C005：timeout")
    check("A2 非 JSON 原样截断",
          upstream_error_text(b"plain gateway error", 5) == "plain")
    # 非 zhanlu 适配器的 official 走同一解析：用假上游返回扁平 5xx
    import official as off_mod

    class _FakeResp:
        status_code = 502

        def json(self):
            return {"errorMessage": "backend  response timeout", "errorCode": "M01C005"}

    class _FakeSess:
        def post(self, *a, **kw):
            return _FakeResp()

    ad = off_mod.OfficialAdapter("off", "off", 1, api_key="sk-test",
                                 base_url="http://127.0.0.1:1/v1")
    ad._tls.session = _FakeSess()
    old_session = ad._session
    ad._session = lambda: _FakeSess()
    try:
        ad.chat({"model": "x", "messages": []}, stream=False)
        check("A2 official 502 抛错", False)
    except Exception as exc:
        check("A2 official 502 可读消息（非 dict 文本）",
              "M01C005" in str(getattr(exc, "message", exc))
              and "errorCode" not in str(getattr(exc, "message", exc)),
              getattr(exc, "message", exc))
    finally:
        ad._session = old_session


def test_stream_mid_error():
    print("== R12 流式中途断流：error 帧 + [DONE]，不计成功 ==")

    class _BrokenStreamAdapter(ScriptAdapter):
        def chat(self, body, stream):
            self.calls += 1
            self.bodies.append(dict(body))
            if stream:
                def gen():
                    yield ('data: {"choices":[{"delta":{"content":"par"}}]}\n\n'
                           ).encode("utf-8")
                    raise RuntimeError("upstream reset mid-stream")
                return gen(), body.get("model"), {}
            return ({"choices": []}, body.get("model"), {})

    a = _BrokenStreamAdapter("a", 1, ["m1"])
    pool = mk_pool([a], retries=0, fail_threshold=5)
    app = mk_app(pool)
    with TestClient(app).stream("POST", "/v1/chat/completions",
                                json={"model": "m1@a", "stream": True,
                                      "messages": []}) as sr:
        body = sr.read()
        check("R12 已转发部分内容", sr.status_code == 200 and b"par" in body,
              (sr.status_code, body[:120]))
    text = body.decode("utf-8", "replace")
    check("R12 流内 error 帧", '"error"' in text and "upstream_unavailable" in text,
          text[-300:])
    check("R12 以 [DONE] 收尾", text.strip().endswith("[DONE]"), text[-80:])
    check("R12 失败记账而非成功",
          a.stats()["ok"] == 0 and a.stats()["fail"] == 1, a.stats())
    rec = app.state.recent_buffer.snapshot(1)
    check("R12 最近请求记失败", bool(rec) and rec[0]["ok"] is False, rec)


def test_config():
    print("== C1 config_editor same_channel_retries ==")
    base = {"host": "127.0.0.1", "port": 8090,
            "channels": [{"id": "a", "kind": "official", "priority": 1}],
            "pool": {"fail_threshold": 3, "cooldown": 300}}
    cfg, errs, _ = validate_config(dict(base))
    check("C1 缺省默认 1", not errs and cfg["pool"]["same_channel_retries"] == 1,
          cfg["pool"])
    cfg2, errs2, _ = validate_config(dict(base, pool={"same_channel_retries": 0}))
    check("C1 0 可关闭", not errs2 and cfg2["pool"]["same_channel_retries"] == 0,
          cfg2["pool"])
    cfg3, errs3, _ = validate_config(dict(base, pool={"same_channel_retries": 99}))
    check("C1 超上限钳到 5", not errs3 and cfg3["pool"]["same_channel_retries"] == 5,
          cfg3["pool"])
    _, errs4, _ = validate_config(dict(base, pool={"same_channel_retries": -1}))
    check("C1 负数报错", any("same_channel_retries" in e for e in errs4), errs4)


def main():
    test_planner()
    test_retry_ok()
    test_rotation()
    test_all_failed()
    test_reject()
    test_retries_zero()
    test_no_breaker()
    test_cid_fallback()
    test_virtual_no_double_fallback()
    test_stream_slow_path()
    test_adapter_flat_error()
    test_retry_skip_auth_status()
    test_upstream_error_text()
    test_stream_mid_error()
    test_config()
    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
