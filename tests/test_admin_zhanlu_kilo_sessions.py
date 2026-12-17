"""管理页「后台任务」显示与结束接口回归测试（纯内存，不碰真实 zl serve）。

运行：C:/Python314/python.exe tests/test_admin_zhanlu_kilo_sessions.py
"""
import os
import sys
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

_fake_app = types.ModuleType("app")
_fake_app.API_KEYS = set()
_fake_app.REQUIRE_KEY = False
sys.modules.setdefault("app", _fake_app)

from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from admin_routes import router as admin_router  # noqa: E402
from base import Adapter  # noqa: E402
from common import RecentBuffer  # noqa: E402
from pool import ChannelPool  # noqa: E402
from zhanlu_kilo_sessions import (ACTIVE_SESSIONS, SessionRegistry,  # noqa: E402
                            describe_request, fingerprint, META_FIELDS,
                            TITLE_MAX)

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS ", name)
    else:
        FAIL += 1
        print("  FAIL ", name, extra)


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


def make_client(cfg):
    app = FastAPI()
    app.include_router(admin_router)
    app.state.config = cfg
    app.state.pool = ChannelPool([A()])
    app.state.recent_buffer = RecentBuffer()
    return TestClient(app, client=("127.0.0.1", 45678))


def clear_all():
    for sid, _ in ACTIVE_SESSIONS.snapshot():
        ACTIVE_SESSIONS.discard(sid)


def test_describe_request():
    print("== R0 会话来源/摘要提取 ==")
    msgs = [
        {"role": "system", "content": "SYS" * 100},
        {"role": "user", "content":
            "\n<system-reminder>\nShell: powershell7+\n"
            "Default cwd: x:\\aidata\\threejs\n</system-reminder>\n\n"
            "请统计 X 盘大小并生成报告，分 20 轮执行"},
        {"role": "assistant", "content": "好的"},
        {"role": "user", "content": "<system-reminder>继续</system-reminder>"},
    ]
    d = describe_request(msgs, {"name": "Trae CN.exe", "kind": "process"},
                         "deepseek-v4.1-flash")
    check("来源客户端", d["caller"] == "Trae CN.exe", d)
    check("工作目录", d["workspace"] == "x:\\aidata\\threejs", d)
    check("摘要剥离注入块", "请统计 X 盘大小" in d["title"]
          and "system-reminder" not in d["title"]
          and "powershell7" not in d["title"], d["title"])
    check("模型名", d["model"] == "deepseek-v4.1-flash", d)
    check("缺省安全", describe_request(None)["caller"] == "-"
          and describe_request(None)["title"] == "")
    long = describe_request([{"role": "user", "content": "任务" * 200}])
    check("摘要截断", len(long["title"]) <= TITLE_MAX + 1
          and long["title"].endswith("…"), long["title"])
    check("不返回请求正文", all(k not in d for k in ("messages", "content", "fingerprint")))
    check("不影响指纹", "请统计 X 盘大小" in fingerprint(msgs))


def test_registry():
    print("== R1 活跃会话明细 ==")
    reg = SessionRegistry()
    calls = []

    def ok_abort(sid):
        calls.append(sid)
        return True

    reg.register("ses_aaa", "x" * 100, ok_abort)
    reg.register("ses_bbb", "y" * 200, lambda sid: False)
    reg.register("ses_ccc", "z" * 300, lambda sid: (_ for _ in ()).throw(RuntimeError("boom")))

    rows = reg.describe_active()
    check("明细条数", len(rows) == 3, rows)
    check("按已运行时间倒序", [r["sid"] for r in rows][0] == "ses_aaa", rows)
    check("带出指纹长度", {r["sid"]: r["chars"] for r in rows}
          == {"ses_aaa": 100, "ses_bbb": 200, "ses_ccc": 300}, rows)
    check("带出已运行秒数", all(isinstance(r["age_sec"], (int, float)) for r in rows), rows)
    check("只带展示用字段，不泄露指纹原文/abort 回调",
          all(set(r) == {"sid", "chars", "age_sec", *META_FIELDS} for r in rows), rows)
    check("老式三参数注册仍安全（缺省元信息）",
          all(r["caller"] == "-" and r["title"] == "" for r in rows), rows)
    check("snapshot 旧格式不变",
          sorted(reg.snapshot()) == [("ses_aaa", 100), ("ses_bbb", 200), ("ses_ccc", 300)])

    print("== R2 严格按完整 sid 结束 ==")
    check("不存在的 sid 不回调", reg.abort_sid("ses_xxx")["found"] is False and not calls)
    check("前缀/模糊匹配一律拒绝",
          reg.abort_sid("ses_a")["found"] is False and not calls)
    check("成功结束并移出登记表",
          reg.abort_sid("ses_aaa") == {"found": True, "ok": True}
          and calls == ["ses_aaa"] and len(reg.describe_active()) == 2)
    check("结束时只用创建它的回调", calls == ["ses_aaa"])
    check("abort 返回 False 时保留条目",
          reg.abort_sid("ses_bbb") == {"found": True, "ok": False}
          and any(r["sid"] == "ses_bbb" for r in reg.describe_active()))
    r = reg.abort_sid("ses_ccc")
    check("abort 抛异常被收敛成 error",
          r.get("found") and not r.get("ok") and "boom" in (r.get("error") or ""), r)
    check("异常时仍保留条目", any(r["sid"] == "ses_ccc" for r in reg.describe_active()))


def test_http():
    print("== H1 鉴权与 overview 字段 ==")
    cfg = {"admin_auth": {"username": "admin", "password": "admin"}}
    c = make_client(cfg)
    calls = []
    clear_all()

    r = c.post("/admin/api/zhanlu/sessions/ses_nope/abort")
    check("未登录被拒", r.status_code == 401, r.status_code)
    check("登录成功", c.post("/admin/api/login", json={"username": "admin",
                                                    "password": "admin"}).status_code == 200)

    ACTIVE_SESSIONS.register("ses_live", "q" * 4096,
                             lambda sid: calls.append(sid) or True,
                             meta=describe_request(
                                 [{"role": "user", "content": "统计 X 盘大小"}],
                                 {"name": "Trae CN.exe"}, "deepseek-v4.1-flash"))
    ACTIVE_SESSIONS.register("ses_other", "w" * 2048, lambda sid: calls.append(sid) or True)
    d = c.get("/admin/api/overview").json()
    rows = d.get("zhanlu_sessions") or []
    check("overview 带出活跃会话", len(rows) == 2, rows)
    live = next((x for x in rows if x["sid"] == "ses_live"), {})
    check("overview 带出来源客户端与标题",
          live.get("caller") == "Trae CN.exe" and live.get("title") == "统计 X 盘大小"
          and live.get("model") == "deepseek-v4.1-flash", live)
    check("接口字段集合稳定",
          all(set(x) == {"sid", "chars", "age_sec", *META_FIELDS} for x in rows), rows)

    print("== H2 结束接口 ==")
    check("非法 sid 400", c.post("/admin/api/zhanlu/sessions/bad/abort").status_code == 400)
    r = c.post("/admin/api/zhanlu/sessions/ses_gone/abort")
    check("已结束/不存在 404", r.status_code == 404, (r.status_code, r.text[:100]))
    check("404 不误杀其他会话", not calls and len(c.get("/admin/api/overview")
          .json().get("zhanlu_sessions") or []) == 2)

    r = c.post("/admin/api/zhanlu/sessions/ses_live/abort")
    check("成功结束返回 ok", r.status_code == 200 and r.json().get("ok") is True, r.text[:150])
    check("只调用目标会话的 abort", calls == ["ses_live"], calls)
    left = c.get("/admin/api/overview").json().get("zhanlu_sessions") or []
    check("结束后 overview 不再显示它", [x["sid"] for x in left] == ["ses_other"], left)

    ACTIVE_SESSIONS.register("ses_fail", "e" * 1024, lambda sid: False)
    r = c.post("/admin/api/zhanlu/sessions/ses_fail/abort")
    check("abort 失败返回 ok=false 且带 error",
          r.status_code == 200 and r.json().get("ok") is False and bool(r.json().get("error")),
          r.text[:150])
    check("失败后仍显示在 overview",
          any(x["sid"] == "ses_fail" for x in (c.get("/admin/api/overview")
              .json().get("zhanlu_sessions") or [])))

    print("== H3 不影响统计口径 ==")
    before = c.get("/admin/api/overview").json()
    before["recent_buffer"] = c.app.state.recent_buffer.snapshot()
    c.post("/admin/api/zhanlu/sessions/ses_other/abort")
    after = c.get("/admin/api/overview").json()
    check("token 统计不变", before["token_history"] == after["token_history"])
    check("请求历史不变", before["recent_buffer"] == c.app.state.recent_buffer.snapshot())
    check("只剩 abort 失败的那条",
          [x["sid"] for x in (after.get("zhanlu_sessions") or [])] == ["ses_fail"],
          after.get("zhanlu_sessions"))
    clear_all()


def main():
    test_describe_request()
    test_registry()
    test_http()
    print("\n合计: %d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
