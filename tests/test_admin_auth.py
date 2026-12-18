"""管理页认证 / 网段白名单回归测试（纯内存，无真实网络）。

运行：C:/Python314/python.exe tests/test_admin_auth.py
"""
import os
import sys
import tempfile
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

_fake_app = types.ModuleType("app")
_fake_app.API_KEYS = set()
_fake_app.REQUIRE_KEY = False
sys.modules.setdefault("app", _fake_app)

from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from admin_auth import (verify_credentials, verify_session, make_session,
                        client_in_networks, list_networks, describe)  # noqa: E402
from admin_routes import router as admin_router  # noqa: E402
from common import RecentBuffer  # noqa: E402
from config_editor import validate_config  # noqa: E402
from pool import ChannelPool  # noqa: E402

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS ", name)
    else:
        FAIL += 1
        print("  FAIL ", name, extra)


from base import Adapter  # noqa: E402


class A(Adapter):
    def __init__(self):
        super().__init__("w", "测试供应商", 1, kind="web")

    def health(self):
        return {"ok": True}

    def supports_model(self, m):
        return True

    def list_models(self):
        return [{"id": "m"}]

    def chat(self, body, stream=False):
        return {}, "m", {}


def make_client(cfg, client_ip="127.0.0.1"):
    app = FastAPI()
    app.include_router(admin_router)
    app.state.config = cfg
    app.state.pool = ChannelPool([A()])
    app.state.recent_buffer = RecentBuffer()
    return TestClient(app, client=(client_ip, 45678))


def main():
    print("== A1 凭据与会话 ==")
    cfg = {"admin_auth": {"username": "admin", "password": "admin"}}
    check("默认账号可登录", verify_credentials(cfg, "admin", "admin"))
    check("错误密码拒绝", not verify_credentials(cfg, "admin", "wrong"))
    tok = make_session(cfg)
    check("会话 token 可校验", verify_session(cfg, tok))
    check("篡改 token 拒绝", not verify_session(cfg, tok[:-2] + "xx"))
    cfg2 = {"admin_auth": {"username": "admin", "password": "newpass"}}
    check("改密码后旧会话失效", not verify_session(cfg2, tok))
    check("默认密码被标记", describe(cfg)["has_default_password"])

    print("== A2 网段白名单 ==")
    nets = list_networks({})
    check("默认含回环", "127.0.0.1/32" in nets, nets)
    check("默认含 100.64.0.0/28", "100.64.0.0/28" in nets, nets)
    check("回环在白名单", client_in_networks("127.0.0.1", nets))
    check("Tailscale 在白名单", client_in_networks("100.64.0.2", nets))
    check("公网 IP 不在白名单", not client_in_networks("8.8.8.8", nets))
    check("100.64.1.1 不在 /28", not client_in_networks("100.64.1.1", nets))
    custom = list_networks({"listen_networks": "10.0.0.0/8, 192.168.1.0/24"})
    check("自定义网段解析", client_in_networks("10.1.2.3", custom), custom)

    print("== A3 HTTP 登录流程 ==")
    c = make_client(cfg)
    r = c.get("/admin/api/overview")
    check("未登录访问被拒", r.status_code == 401, r.status_code)
    r = c.post("/admin/api/login", json={"username": "admin", "password": "bad"})
    check("错误密码 401", r.status_code == 401, r.status_code)
    r = c.post("/admin/api/login", json={"username": "admin", "password": "admin"})
    check("登录成功", r.status_code == 200 and r.json().get("ok"), r.text[:120])
    check("登录设置 cookie", COOKIE in r.headers.get("set-cookie", ""),
          r.headers.get("set-cookie", ""))
    r = c.get("/admin/api/overview")
    check("带 cookie 可访问", r.status_code == 200, r.status_code)
    r = c.get("/admin/api/session")
    check("会话端点返回已登录", r.json().get("authenticated") is True, r.text[:120])

    print("== A3h 请求历史容量 ==")
    hc = make_client(cfg)
    hc.post("/admin/api/login", json={"username": "admin", "password": "admin"})
    for i in range(45):
        hc.app.state.recent_buffer.add(time="T%02d" % i, caller="Trae", ok=True)
    hist = hc.get("/admin/api/overview").json().get("recent") or []
    check("overview 带出全部历史（非 30 条截断）", len(hist) == 45, len(hist))
    check("历史顺序最旧在前、前端再 reverse", hist[0]["time"] == "T00"
          and hist[-1]["time"] == "T44", (hist[0]["time"], hist[-1]["time"]))

    c.post("/admin/api/logout")
    check("退出后访问被拒", c.get("/admin/api/overview").status_code == 401)

    print("== A3b 总览带出模型能力 ==")
    cap_cfg = {"admin_auth": {"username": "admin", "password": "admin"},
               "model_pool": [{"id": "m", "providers": ["w"], "enabled": True,
                               "capabilities": ["text", "image"],
                               "image_data_uri": True}],
               "auto_router": {"enabled": True, "id": "auto-router",
                               "candidates": [{"model": "m", "providers": ["w"]}]},
               "auto_pools": [{"enabled": True, "id": "coding-plan",
                               "candidates": [{"model": "m2", "providers": ["w"],
                                               "capabilities": ["text", "image"]}]}]}
    cc = make_client(cap_cfg)
    cc.post("/admin/api/login", json={"username": "admin", "password": "admin"})
    rows = cc.get("/admin/api/overview").json().get("model_pool") or []
    cap_row = next((m for m in rows if m.get("id") == "m"), None)
    check("总览保留 capabilities", bool(cap_row)
          and cap_row.get("capabilities") == ["text", "image"], rows)
    check("总览保留 image_data_uri", bool(cap_row)
          and cap_row.get("image_data_uri") is True, rows)

    views = cc.get("/admin/api/overview").json().get("pool_views") or []
    check("总览资源池分组不重复（内置池即 auto-router）",
          [v.get("id") for v in views] == ["auto-router", "coding-plan"],
          [v.get("id") for v in views])
    builtin_view = views[0] if views else {}
    check("内置池标为 auto-router",
          builtin_view.get("builtin") is True
          and builtin_view.get("label") == "auto-router", builtin_view)
    custom = next((v for v in views if v.get("id") == "coding-plan"), None)
    check("自定义池候选模型在总览可见",
          bool(custom) and [r.get("id") for r in custom.get("rows", [])] == ["m2"]
          and custom["rows"][0].get("capabilities") == ["text", "image"], custom)

    print("== A3c 最近请求重启续存 ==")
    with tempfile.TemporaryDirectory() as td:
        rp = os.path.join(td, "nested", "recent.json")
        rb = RecentBuffer(capacity=3, path=rp)
        rb.add(model="m1", ok=True, extra="带中文")
        rb.add(model="m2", ok=False)
        check("落盘文件已生成", os.path.exists(rp), rp)
        revived = RecentBuffer(capacity=3, path=rp)
        rows = revived.snapshot()
        check("重启后记录续上", [r.get("model") for r in rows] == ["m1", "m2"], rows)
        check("中文与附加字段保留", rows[0].get("extra") == "带中文", rows)
        rb.add(model="m3"); rb.add(model="m4")
        check("容量截断", len(RecentBuffer(capacity=3, path=rp).snapshot()) == 3)
        revived.clear()
        check("清空同步落盘", not RecentBuffer(capacity=3, path=rp).snapshot())
        with open(rp, "w", encoding="utf-8") as f:
            f.write("{坏掉的 json")
        check("坏文件不挡启动", RecentBuffer(path=rp).snapshot() == [])
    check("无 path 仍是纯内存", RecentBuffer().path is None)

    print("== A4 非白名单来源 ==")
    c2 = make_client(cfg, "8.8.8.8")
    check("外网 IP 登录被拒", c2.post("/admin/api/login",
          json={"username": "admin", "password": "admin"}).status_code == 403)

    print("== A5 配置校验保留新字段 ==")
    out, errors, warnings = validate_config({
        "host": "0.0.0.0", "port": 8090, "channels": [],
        "listen_networks": ["127.0.0.1/32", "100.64.0.0/28"],
        "admin_auth": {"username": "root", "password": "secret"},
    })
    check("配置校验无错误", not errors, errors)
    check("网段保留", out["listen_networks"] == ["127.0.0.1/32", "100.64.0.0/28"],
          out.get("listen_networks"))
    check("账号保留", out["admin_auth"] == {"username": "root", "password": "secret"},
          out.get("admin_auth"))
    out2, _, _ = validate_config({"admin_auth": {"username": "root", "password": "••••"}},
                                 old_cfg={"admin_auth": {"username": "root",
                                                         "password": "keepme"}})
    check("掩码密码沿用旧值", out2["admin_auth"]["password"] == "keepme",
          out2["admin_auth"])

    print("== A6 重置性能统计保留请求历史 ==")
    rc = make_client(cfg)
    rc.post("/admin/api/login", json={"username": "admin", "password": "admin"})
    for i in range(3):
        rc.app.state.recent_buffer.add(time="R%d" % i, caller="Trae", ok=True)
    ad = rc.app.state.pool.adapters[0]
    ad.record(True, latency=1.5, prompt_tokens=10, completion_tokens=2)
    check("重置前有调用统计", ad.stats()["ok"] == 1)
    r = rc.post("/admin/api/stats/reset")
    body = r.json()
    check("默认重置成功", r.status_code == 200 and body.get("ok"), r.text[:160])
    check("默认不清请求历史", len(rc.app.state.recent_buffer.snapshot()) == 3,
          len(rc.app.state.recent_buffer.snapshot()))
    check("cleared.recent_requests=False", body["cleared"]["recent_requests"] is False,
          body["cleared"])
    check("preserved 含 recent_requests/token", "recent_requests" in body["preserved"]
          and "token_history" in body["preserved"], body["preserved"])
    check("调用统计已清零", ad.stats()["ok"] == 0 and ad.stats()["fail"] == 0)
    check("本次 token 未清零", ad.stats()["prompt_tokens"] == 10)
    r2 = rc.post("/admin/api/stats/reset", json={"keep_recent": True})
    check("显式 keep_recent 仍保留", len(rc.app.state.recent_buffer.snapshot()) == 3)
    r3 = rc.post("/admin/api/stats/reset", json={"keep_recent": False})
    check("显式关闭才清历史", r3.json()["cleared"]["recent_requests"] is True
          and len(rc.app.state.recent_buffer.snapshot()) == 0, r3.text[:160])

    print("\n%d PASS, %d FAIL" % (PASS, FAIL))
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    from admin_auth import COOKIE_NAME as COOKIE
    sys.exit(main())
