"""
供应商可达性监测回归测试（纯内存，无真实网络）

覆盖：
  H1 配置校验/归一化（interval 下限、bool 字符串）
  H2 连续失败迟滞：达到阈值才判不可达；连续成功才恢复
  H3 auto_disable=false 只记录不拦截
  H4 不可达供应商的的模型从 /v1/models 与路由白名单中同步消失
  H5 裸名不再被已停用/不可达供应商误判为 ambiguous
  H6 显式 @cid 指向不可达供应商 -> 503 channel_unavailable
  H7 手工检测指定供应商 / 恢复时清掉旧熔断

运行：C:/Python314/python.exe tests/test_health_monitor.py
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
from factory import build_adapters  # noqa: E402
from health_monitor import HealthMonitor, normalize_config  # noqa: E402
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
    def __init__(self, cid, priority, models=None, ok=True, detail=""):
        super().__init__(cid, "mem-" + cid, priority)
        self.models = models or ["m1"]
        self.hc_ok = ok
        self.hc_detail = detail
        self.last_body = None

    def supports_model(self, model):
        return model in self.models

    def list_models(self):
        return [{"id": m, "owned_by": self.cid} for m in self.models]

    def health(self):
        return {"ok": self.hc_ok, "detail": self.hc_detail}

    def chat(self, body, stream):
        self.last_body = dict(body)
        return {"choices": [{"message": {"content": "ok"}}], "model": body.get("model")}, \
            body.get("model"), {"prompt_tokens": 1, "completion_tokens": 1}


def make_monitor(cfg, pool_box, fail=2, ok=2):
    cfg = dict(cfg or {})
    cfg.update({"interval": 9999, "fail_threshold": fail, "ok_threshold": ok})
    m = HealthMonitor(cfg, get_pool=lambda: pool_box[0])
    return m


def main():
    global PASS, FAIL
    print("== H1 配置校验/归一化 ==")
    c = normalize_config({"interval": 3, "fail_threshold": "x", "enabled": "false",
                          "auto_disable": "yes"})
    check("interval 下限 10", c["interval"] == 10, c)
    check("非法数字回落默认", c["fail_threshold"] == 2, c)
    check("字符串 bool", c["enabled"] is False and c["auto_disable"] is True, c)
    out, errors, warnings = validate_config({
        "host": "127.0.0.1", "port": 8090, "keys": [], "channels": [],
        "health_check": {"interval": 5, "fail_threshold": 0},
    })
    check("坏配置写入 errors", len(errors) == 2, errors)
    check("合法值保留", out["health_check"]["ok_threshold"] == 2, out["health_check"])

    print("== H2 连续失败迟滞与恢复 ==")
    a = MemAdapter("a", 1, ["m1"], ok=False, detail="connect refused")
    box = [None]
    mon = make_monitor({}, box, fail=2, ok=2)
    p = ChannelPool([a], model_pool=[{"id": "m1", "providers": ["a"]}],
                    health_monitor=mon)
    box[0] = p
    s1 = mon.check_all()["a"]
    check("第一次失败未判不可达", not s1["down"] and s1["fail_streak"] == 1, s1)
    check("首次探测计入健康度分母", (s1["probe_ok"], s1["probe_total"],
                                     s1["health_rate"]) == (0, 1, 0.0), s1)
    s2 = mon.check_all()["a"]
    check("连续两次失败判不可达", s2["down"] is True, s2)
    check("快照含探测耗时", s2["check_latency"] >= 0, s2)
    a.hc_ok = True
    s3 = mon.check_all()["a"]
    check("单次成功仍保持不可达(迟滞)", s3["down"] is True, s3)
    s4 = mon.check_all()["a"]
    check("连续两次成功恢复", s4["down"] is False and s4["ok_streak"] == 2, s4)
    check("健康度按存活/总数累计", (s4["probe_ok"], s4["probe_total"],
                                    s4["health_rate"]) == (2, 4, 50.0), s4)
    check("snapshot 带出健康度", mon.snapshot("a")["health_rate"] == 50.0,
          mon.snapshot("a"))

    print("== H3 auto_disable=false 只记录不拦截 ==")
    a2 = MemAdapter("a", 1, ["m1"], ok=False)
    box2 = [None]
    mon2 = make_monitor({"auto_disable": False}, box2, fail=1)
    p2 = ChannelPool([a2], health_monitor=mon2)
    box2[0] = p2
    mon2.check_all()
    check("判定 down 但不拦截", mon2.is_down("a") and p2.is_reachable("a"), p2.snapshot())

    print("== H4 不可达供应商的模型同步停用 ==")
    a3 = MemAdapter("a", 1, ["m1"], ok=True)
    b3 = MemAdapter("b", 2, ["m1"], ok=True)
    box3 = [None]
    mon3 = make_monitor({}, box3, fail=1)
    p3 = ChannelPool([a3, b3], model_pool=[
        {"id": "m1", "providers": ["a", "b"], "enabled": True}],
        auto_router_config={"enabled": False}, health_monitor=mon3)
    box3[0] = p3
    ids = [m["id"] for m in aggregate_models(p3)]
    check("两个供应商两个变体", ids == ["m1@a", "m1@b"], ids)
    check("裸名可用(单供应商视图)", p3.pool_providers_for("m1") == ["a", "b"],
          p3.pool_providers_for("m1"))
    a3.hc_ok = False
    mon3.check_all(["a"])
    ids = [m["id"] for m in aggregate_models(p3)]
    check("不可达后其下模型消失", ids == ["m1@b"], ids)
    check("白名单同步过滤", p3.pool_providers_for("m1") == ["b"],
          p3.pool_providers_for("m1"))
    check("available 排除不可达", [x.cid for x in p3.available("m1")] == ["b"],
          [x.cid for x in p3.available("m1")])

    print("== H5 裸名不再误判歧义 ==")
    a4 = MemAdapter("a", 1, ["m1"])
    b4 = MemAdapter("b", 2, ["m1"])
    b4.enabled = False
    p4 = ChannelPool([a4, b4], model_pool=[
        {"id": "m1", "providers": ["a", "b"], "enabled": True}])
    check("停用供应商不算歧义", p4.pool_providers_for("m1") == ["a"],
          p4.pool_providers_for("m1"))

    print("== H6 HTTP 层：显式 @不可达供应商返回 503 ==")
    a5 = MemAdapter("a", 1, ["m1"], ok=False, detail="network down")
    box5 = [None]
    mon5 = make_monitor({}, box5, fail=1)
    p5 = ChannelPool([a5], model_pool=[{"id": "m1", "providers": ["a"]}],
                     auto_router_config={"enabled": False}, health_monitor=mon5)
    box5[0] = p5
    mon5.check_all()
    app = FastAPI()
    app.include_router(api_router)
    app.state.pool = p5
    app.state.recent_buffer = RecentBuffer()
    c = TestClient(app)
    r = c.post("/v1/chat/completions", json={"model": "m1@a", "messages": []})
    check("m1@a -> 503", r.status_code == 503, (r.status_code, r.text[:200]))
    check("错误类型 channel_unavailable",
          r.json().get("error", {}).get("type") == "channel_unavailable", r.text[:200])
    models = c.get("/v1/models").json()["data"]
    check("/v1/models 不含不可用模型", all(m["id"] != "m1@a" for m in models), models)
    hz = c.get("/healthz").json()
    check("healthz 带监测信息", hz.get("health_check", {}).get("down") == ["a"], hz)

    print("== H7 手工检测 + 恢复清熔断 ==")
    a5.hc_ok = True
    res = mon5.check_all(["a"])
    check("手工指定 cid 生效", list(res) == ["a"], res)
    check("单次成功仍在迟滞期", res["a"]["down"] is True, res)
    res = mon5.check_all(["a"])
    check("恢复后 down 清零", not res["a"]["down"], res)
    p5._breakers["a"].record_failure()
    p5._breakers["a"].record_failure()
    a5.hc_ok = False
    mon5.check_all(["a"])
    a5.hc_ok = True
    mon5.check_all(["a"])
    mon5.check_all(["a"])
    check("恢复时复位旧熔断", p5._breakers["a"].snapshot()["state"] == "closed",
          p5._breakers["a"].snapshot())

    print("== H8 配置页「停用」真正落到适配器 ==")
    ads = build_adapters({"channels": [
        {"id": "o", "kind": "official", "enabled": False, "priority": 1,
         "api_key": "sk-test"},
        {"id": "m", "kind": "mobilework", "enabled": False, "priority": 2},
        {"id": "w2", "kind": "web", "enabled": True, "priority": 3,
         "account": {"mobile": "13900000000", "password": "x"}},
    ]})
    check("official/mobilework 停用生效",
          [a.enabled for a in ads] == [False, False, True],
          [(a.cid, a.enabled) for a in ads])

    print("\n%d PASS, %d FAIL" % (PASS, FAIL))
    return 0 if FAIL == 0 else 1


# --- 风控冷却必须即时生效，不走连续失败迟滞 ---
def test_risk_cooldown_immediate_unreachable():
    from health_monitor import normalize_config
    from pool import ChannelPool

    class G:
        def __init__(self, down): self.down = down
        def in_cooldown(self): return self.down

    class A:
        def __init__(self, cid, down):
            self.cid, self.enabled, self.guard, self.priority = cid, True, G(down), 1
        def health(self): return {"ok": not self.guard.down}
        def supports_model(self, m): return True
        def list_models(self): return ["m"]

    mon = type("M", (), {"cfg": normalize_config({}),
                         "is_down": lambda self, cid: False})()
    p = ChannelPool([A("bad", True), A("good", False)], health_monitor=mon)
    check("风控冷却即时不可达", not p.is_reachable("bad"), p.is_reachable("bad"))
    check("正常供应商不受影响", p.is_reachable("good"), p.is_reachable("good"))
    check("不可达供应商的候选被剔除",
          [x.cid for x in p.available("m")] == ["good"],
          [x.cid for x in p.available("m")])



# --- 总览资源池：配置归因不能被可用性过滤掉 ---
def test_overview_keeps_provider_attribution():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from admin_routes import router as admin_router
    from common import RecentBuffer
    from pool import ChannelPool

    class G:
        def in_cooldown(self): return True
        def cooldown_remaining(self): return 100

    class A(Adapter):
        def __init__(self, cid, guard=None):
            super().__init__(cid, cid, 1)
            self.guard = guard
            self.hc_ok = True
        def health(self): return {"ok": self.hc_ok}
        def supports_model(self, m): return True
        def list_models(self): return [{"id": "m1"}]
        def chat(self, body, stream=False): pass

    web = A("web", G())
    p = ChannelPool([web],
                    model_pool=[{"id": "m1", "providers": ["web"], "enabled": True}])
    app = FastAPI()
    app.include_router(admin_router)
    app.state.pool = p
    app.state.recent_buffer = RecentBuffer()
    app.state.config = {"model_pool": [{"id": "m1", "providers": ["web"], "enabled": True}]}
    c = TestClient(app, client=("127.0.0.1", 45678))
    c.post("/admin/api/login", json={"username": "admin", "password": "admin"})
    d = c.get("/admin/api/overview").json()
    item = next(x for x in d["model_pool"] if x["id"] == "m1")
    check("风控中的供应商仍保留归因", item["providers"] == ["web"], item)
    check("可用性单列标记", item["provider_states"]["web"] == "cooling", item)
    check("可用列表为空", item["available_providers"] == [], item)
    check("总览带运行状态", d["provider_runtime"]["web"]["state"] == "cooling",
          d.get("provider_runtime"))

    cfg = c.get("/admin/api/config").json()
    check("配置接口带运行状态",
          cfg["provider_runtime"]["web"]["state"] == "cooling",
          cfg.get("provider_runtime"))


def test_quiet_and_reset():
    print("== H6 安静时段与统计重置 ==")
    a = MemAdapter("a", 1, ["m1"], ok=False)
    box = [None]
    flag = [True]
    mon = HealthMonitor({}, get_pool=lambda: box[0], is_quiet=lambda: flag[0])
    p = ChannelPool([a], model_pool=[{"id": "m1", "providers": ["a"]}],
                    health_monitor=mon)
    box[0] = p
    out = mon.check_all()
    check("安静时段跳过探测", not out and not mon.snapshot(), (out, mon.snapshot()))
    flag[0] = False
    mon.check_all()
    mon.check_all()
    s = mon.snapshot("a")
    check("退出后恢复累计", s["probe_total"] == 2 and s["health_rate"] == 0.0, s)
    mon.reset_stats()
    s2 = mon.snapshot("a")
    check("重置清统计但保留判定",
          s2["probe_total"] == 0 and s2["health_rate"] is None and s2["down"] is True, s2)


def test_healthz_async_and_lag_watch():
    """2026-12-30：healthz 必须 async（绕过 anyio 线程池饱和），并挂卡顿探针。"""
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    routes = (root / "app" / "routes.py").read_text(encoding="utf-8")
    app_src = (root / "app" / "app.py").read_text(encoding="utf-8")
    check("healthz 是 async def", '@router.get("/healthz")\nasync def healthz' in routes)
    i = routes.find("async def healthz")
    seg = routes[i:routes.find("\ndef aggregate_models", i)]
    check("healthz 不调 pool.snapshot()", "adapters = pool.snapshot()" not in seg)
    check("有事件循环卡顿探针", "async def _loop_lag_watch" in app_src
          and "asyncio.create_task(_loop_lag_watch())" in app_src)
    i = app_src.find("async def _loop_lag_watch")
    seg = app_src[i:app_src.find("\ndef create_app", i)]
    check("卡顿栈打印最内层帧", "traceback.format_stack(frame)" in seg
          and "frames[-25:]" in seg)


if __name__ == "__main__":
    main()
    test_risk_cooldown_immediate_unreachable()
    test_overview_keeps_provider_attribution()
    test_quiet_and_reset()
    test_healthz_async_and_lag_watch()
    print("\n最终 %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(0 if FAIL == 0 else 1)
