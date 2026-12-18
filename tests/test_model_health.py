"""
模型级可用性检测回归测试（纯内存 + 可控探针，不打真实上游）

覆盖：
  M1 配置归一化（默认值 / 下限 / 0~1 截断 / 探测默认关闭）
  M2 真实调用成功率聚合（样本不足不判失败、达标与不达标）
  M3 权威清单缺失判 missing；非权威清单（内置/配置表）不误杀
  M4 极小探测默认不发 chat；开启后对无真实调用样本的模型探一次，web 永不探
  M5 拦截口径：missing 默认拦、failing 默认只告警、可配置改拦
  M6 池子/对外模型列表同步收窄（pool_providers_for / available / /v1/models）
  M7 路由埋点：真实调用喂入统计
  M8 权威清单存在但上游无可用提供商：探失败优先判 probe_failed 并拦截
  M9 响应耗时统计（资源池「响应快优先」排序的依据）
  M10 模型未就绪：离线错误压过历史成功率、单独计数、硬拦截、TTL 恢复

运行：C:/Python314/python.exe tests/test_model_health.py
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

import model_health  # noqa: E402
from base import Adapter  # noqa: E402
from common import RecentBuffer  # noqa: E402
from config_editor import validate_config  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from model_health import ModelHealth, normalize_config, DEFAULT_CONFIG  # noqa: E402
from pool import ChannelPool  # noqa: E402
from routes import router as api_router  # noqa: E402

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

    def __init__(self, cid, priority=1, models=None, kind="official", fail=False):
        super().__init__(cid, "mem-" + cid, priority)
        self.kind = kind
        self.models = models or ["m1"]
        self.calls = 0
        self.last_body = None
        self.fail = fail

    def supports_model(self, model):
        return model in self.models

    def list_models(self):
        return [{"id": m, "owned_by": self.cid} for m in self.models]

    def health(self):
        return {"ok": True, "detail": "mem"}

    def chat(self, body, stream):
        self.calls += 1
        self.last_body = dict(body)
        if self.fail:
            raise RuntimeError("所有指定模型均无可用提供商")
        return {"choices": [{"message": {"content": "ok"}}], "model": body.get("model")}, \
            body.get("model"), {"prompt_tokens": 1, "completion_tokens": 1}


def catalog(present, authoritative=True, source="upstream"):
    return {"present": present, "authoritative": authoritative, "source": source,
            "count": 1, "error": "", "checked_at": 1.0}


def make_pool(adapter, mh=None, mid="m1"):
    return ChannelPool([adapter],
                       model_pool=[{"id": mid, "providers": [adapter.cid], "enabled": True}],
                       auto_router_config={"enabled": False}, model_health=mh)


def test_config():
    print("== M1 配置归一化 ==")
    c = normalize_config(None)
    check("默认开启、间隔 300", c["enabled"] and c["interval"] == 300, c)
    check("极小探测默认关闭", c["probe"]["enabled"] is False, c["probe"])
    c2 = normalize_config({"interval": 3, "min_calls": 0, "min_success_rate": 9,
                           "enabled": "false", "probe": {"max_tokens": 0}})
    check("间隔下限 30", c2["interval"] == 30, c2)
    check("样本数下限 1", c2["min_calls"] == 1, c2)
    check("成功率截断到 1", c2["min_success_rate"] == 1.0, c2)
    check("字符串 bool 解析", c2["enabled"] is False, c2)
    check("max_tokens 下限 1", c2["probe"]["max_tokens"] == 1, c2["probe"])

    out, errs, _ = validate_config({})
    check("配置校验补出 model_health 默认段",
          out.get("model_health", {}).get("probe", {}).get("enabled") is False,
          (out.get("model_health"), errs))
    out2, errs2, _ = validate_config({"model_health": "bad"})
    check("非对象配置被拦截", bool(errs2), errs2)


def test_calls():
    print("== M2 真实调用成功率 ==")
    mh = ModelHealth({"min_calls": 3, "min_success_rate": 0.6})
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", False, "boom", latency=1.2)
    s = mh.state_for("m1", "a")
    check("样本不足不判失败", s["state"] == "ok", s)
    check("成功/失败次数累计", (s["ok"], s["fail"], s["calls"]) == (1, 1, 2), s)
    check("真实调用计入健康度", (s["health_ok"], s["health_total"],
                                 s["health_rate"]) == (1, 2, 50.0), s)
    mh.record_call("m1", "a", False, "again")
    s = mh.state_for("m1", "a")
    check("样本达标且成功率低 -> failing", s["state"] == "failing", s)
    check("成功率 33.3%", s["success_rate"] == 33.3, s)
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", True)
    check("成功率恢复 -> ok", mh.state_for("m1", "a")["state"] == "ok",
          mh.state_for("m1", "a"))
    mh.record_call("m1", "none", False, "no channel")
    check("source=none 不计样本", mh.state_for("m1", "none")["calls"] == 0,
          mh.state_for("m1", "none"))
    mh.reset_calls()
    check("重置样本后回到未验证", mh.state_for("m1", "a")["state"] == "unverified",
          mh.state_for("m1", "a"))


def test_catalog():
    print("== M3 清单核对 ==")
    mh = ModelHealth({})
    mh._catalog[("m1", "a")] = catalog(False)
    mh.judge_all()
    check("权威清单无此模型 -> missing", mh.state_for("m1", "a")["state"] == "missing",
          mh.state_for("m1", "a"))
    mh._catalog[("m1", "a")] = catalog(False, authoritative=False, source="builtin")
    mh.judge_all()
    check("内置清单不误判下架", mh.state_for("m1", "a")["state"] == "unverified",
          mh.state_for("m1", "a"))
    mh._catalog[("m1", "a")] = catalog(True)
    mh.judge_all()
    check("清单中存在 -> ok", mh.state_for("m1", "a")["state"] == "ok",
          mh.state_for("m1", "a"))
    # 清单权威下架优先于成功调用记录
    for _ in range(5):
        mh.record_call("m1", "a", True)
    mh._catalog[("m1", "a")] = catalog(False)
    mh.judge_all()
    check("权威下架优先于成功率", mh.state_for("m1", "a")["state"] == "missing",
          mh.state_for("m1", "a"))


def test_probe():
    print("== M4 极小探测 ==")
    orig = model_health.probe_channel
    model_health.probe_channel = lambda ch: {
        "models": [{"id": "m1", "source": "upstream"}], "note": "", "error": ""}
    try:
        a = MemAdapter("a")
        pool = make_pool(a)
        holder = [pool]
        mh = ModelHealth({"catalog_check": False, "probe": {"enabled": False}},
                         get_pool=lambda: holder[0],
                         get_config=lambda: {"channels": [{"id": "a", "kind": "official"}]})
        pool.model_health = mh
        mh.check_all()
        check("探测默认关闭时不打 chat", a.calls == 0, a.calls)

        mh.update_config({"catalog_check": False,
                          "probe": {"enabled": True, "max_tokens": 1, "timeout": 5}})
        mh.check_all()
        check("开启后对无覆盖通道探一次", a.calls == 1, a.calls)
        check("探测 max_tokens=1", a.last_body.get("max_tokens") == 1, a.last_body)
        check("探测结果写入状态", mh.state_for("m1", "a")["state"] == "ok",
              mh.state_for("m1", "a"))
        s = mh.state_for("m1", "a")
        check("极小探测计入健康度", (s["health_ok"], s["health_total"],
                                     s["health_rate"]) == (1, 1, 100.0), s)
        check("探测耗时随状态输出", s["latency_source"] == "probe"
              and s["latency"] is not None, s)
        mh.update_config({"catalog_check": False, "probe": {"enabled": False}})
        mh.judge_all()
        check("关闭探测后不再用旧探测耗时", mh.state_for("m1", "a")["latency"] is None,
              mh.state_for("m1", "a"))

        w = MemAdapter("w", kind="web")
        pw = make_pool(w, mid="m2")
        holder[0] = pw
        mh2 = ModelHealth({"catalog_check": False,
                           "probe": {"enabled": True, "max_tokens": 1}},
                          get_pool=lambda: holder[0],
                          get_config=lambda: {"channels": [{"id": "w", "kind": "web"}]})
        pw.model_health = mh2
        mh2.check_all()
        check("web 通道永不主动探测", w.calls == 0, w.calls)
    finally:
        model_health.probe_channel = orig


def test_usable_and_pool():
    print("== M5/M6 拦截口径与对外模型面 ==")
    a = MemAdapter("a")
    mh = ModelHealth({"auto_disable_missing": True, "auto_disable_failing": False})
    mh._catalog[("m1", "a")] = catalog(False)
    mh.judge_all()
    check("missing 默认拦截", mh.is_model_usable("m1", "a") is False,
          mh.state_for("m1", "a"))
    p = make_pool(a, mh)
    check("池子可用供应商为空", p.pool_providers_for("m1") == [],
          p.pool_providers_for("m1"))
    check("available 不含该模型", p.available("m1") == [], p.available("m1"))

    mh.update_config({"auto_disable_missing": False})
    mh.judge_all()
    check("关掉自动停用后放行", mh.is_model_usable("m1", "a") is True,
          mh.cfg)
    check("池子恢复可用", p.pool_providers_for("m1") == ["a"],
          p.pool_providers_for("m1"))

    for _ in range(5):
        mh.record_call("m1", "a", False, "bad")
    check("failing 默认只告警", mh.is_model_usable("m1", "a") is True,
          mh.state_for("m1", "a"))
    mh.update_config({"auto_disable_failing": True})
    mh.judge_all()
    check("开启后 failing 也拦截", mh.is_model_usable("m1", "a") is False,
          mh.state_for("m1", "a"))

    # 未启用检测时一律放行
    off = ModelHealth({"enabled": False})
    off._catalog[("m1", "a")] = catalog(False)
    off.judge_all()
    check("整体关闭检测后不拦截", off.is_model_usable("m1", "a") is True, off.cfg)


def test_api_and_wiring():
    print("== M7 路由埋点与对外接口 ==")
    a = MemAdapter("a")
    mh = ModelHealth({})
    p = make_pool(a, mh)
    app = FastAPI()
    app.include_router(api_router)
    app.state.pool = p
    app.state.config = {}
    app.state.recent_buffer = RecentBuffer()
    app.state.model_health = mh
    c = TestClient(app)
    r = c.post("/v1/chat/completions", json={"model": "m1@a", "messages": []})
    check("真实调用成功", r.status_code == 200, (r.status_code, r.text[:200]))
    s = mh.state_for("m1", "a")
    check("调用结果喂入统计", s["calls"] == 1 and s["ok"] == 1, s)
    check("快照按 model+cid 给出", len(mh.snapshot()) == 1, mh.snapshot())
    check("describe 带状态计数", mh.describe()["states"].get("ok") == 1,
          mh.describe())

    mh._catalog[("m1", "a")] = catalog(False)
    mh.judge_all()
    models = c.get("/v1/models").json()["data"]
    check("/v1/models 不含已下架模型", all(m["id"] != "m1@a" for m in models), models)


def test_catalog_present_but_probe_failed():
    print("== M8 清单在但上游无可用提供商 ==")
    orig = model_health.probe_channel
    model_health.probe_channel = lambda ch: {
        "models": [{"id": "m1", "source": "upstream"}], "note": "", "error": ""}
    try:
        a = MemAdapter("a", fail=True)
        pool = make_pool(a)
        holder = [pool]
        cfg = {"catalog_check": True,
               "probe": {"enabled": True, "max_tokens": 1, "timeout": 5}}
        mh = ModelHealth(cfg, get_pool=lambda: holder[0],
                         get_config=lambda: {"channels": [{"id": "a", "kind": "official"}]})
        pool.model_health = mh

        mh.check_all()
        s = mh.state_for("m1", "a")
        check("清单存在也执行极小探测", a.calls == 1, a.calls)
        check("探失败优先于清单存在", s["state"] == "probe_failed", s)
        check("错误原因透传到状态", "无可用提供商" in s["reason"], s)
        check("探失败默认拦截", mh.is_model_usable("m1", "a") is False, s)
        check("池子同步不可用", pool.pool_providers_for("m1") == [],
              pool.pool_providers_for("m1"))

        a.calls = 0
        mh.check_all()
        check("后台轮询冷却内不重复探测", a.calls == 0, a.calls)
        mh.check_all(force=True)
        check("手工检测强制重探", a.calls == 1, a.calls)

        mh.update_config({"catalog_check": True, "probe": {"enabled": False}})
        mh.judge_all()
        check("关闭极小探测后按清单放行", mh.is_model_usable("m1", "a") is True,
              mh.state_for("m1", "a"))
    finally:
        model_health.probe_channel = orig


def test_latency():
    print("== M9 响应耗时统计 ==")
    mh = ModelHealth({"min_calls": 3})
    check("未检测时延迟为空", mh.state_for("m1", "a")["latency"] is None,
          mh.state_for("m1", "a"))
    mh.record_call("m1", "a", True, latency=0.2)
    mh.record_call("m1", "a", True, latency=0.4)
    s = mh.state_for("m1", "a")
    check("真实调用延迟取平均", abs(s["latency"] - 0.3) < 1e-6, s)
    check("延迟来源标记为真实调用", s["latency_source"] == "real", s)
    mh.record_call("m1", "a", False, "boom", latency=1.0)
    s = mh.state_for("m1", "a")
    check("失败样本也计入平均", abs(s["latency"] - 0.533) < 0.002, s)
    mh.record_call("m1", "a", True)  # 无耗时的样本不参与平均
    check("无耗时样本不稀释平均", abs(mh.state_for("m1", "a")["latency"] - 0.533) < 0.002,
          mh.state_for("m1", "a"))
    mh.reset_calls()
    check("清样本后延迟清空", mh.state_for("m1", "a")["latency"] is None,
          mh.state_for("m1", "a"))
    check("清样本后来源清空", mh.state_for("m1", "a")["latency_source"] is None,
          mh.state_for("m1", "a"))
    check("清样本后健康度归零", mh.state_for("m1", "a")["health_total"] == 0
          and mh.state_for("m1", "a")["health_rate"] is None,
          mh.state_for("m1", "a"))


def test_quiet_and_reset():
    print("== M10 安静时段跳过与全量重置 ==")
    a = MemAdapter("a")
    pool = make_pool(a)
    holder = [pool]
    quiet = [True]
    mh = ModelHealth({}, get_pool=lambda: holder[0],
                     get_config=lambda: {"channels": [{"id": "a", "kind": "official"}]},
                     is_quiet=lambda: quiet[0])
    pool.model_health = mh
    orig = model_health.probe_channel
    model_health.probe_channel = lambda ch: {
        "models": [{"id": "m1", "source": "upstream"}], "note": "", "error": ""}
    try:
        rows = mh.check_all(force=True)
        check("安静时段跳过清单核对", not rows, rows)
        check("安静时段不累计健康度", mh.state_for("m1", "a")["health_total"] == 0,
              mh.state_for("m1", "a"))
        mh.record_call("m1", "a", True, latency=0.5)
        check("真实调用照常计入统计", mh.state_for("m1", "a")["health_total"] == 1,
              mh.state_for("m1", "a"))
        quiet[0] = False
        mh.check_all()
        check("退出安静时段后恢复核对", mh.state_for("m1", "a")["catalog"] is not None,
              mh.state_for("m1", "a"))
        mh.reset_all()
        s = mh.state_for("m1", "a")
        check("全量重置清统计与结论", s["calls"] == 0 and s["health_total"] == 0
              and s["catalog"] is None and s["state"] == "unverified", s)
    finally:
        model_health.probe_channel = orig


def test_quota_exhausted_not_counted():
    print("== M7 额度耗尽不进健康度 ==")
    qerr = "已达到 Token Plan 用量上限：请升级 Token Plan 套餐或购买积分补充用量。 (2056)"
    check("额度错误识别", model_health.is_quota_exhausted(qerr), qerr)
    check("额度错误识别-英文", model_health.is_quota_exhausted("insufficient_quota"))
    check("网络错误不误判", not model_health.is_quota_exhausted("Connection timeout"))
    check("模型下架不误判", not model_health.is_quota_exhausted("所有指定模型均无可用提供商"))

    mh = ModelHealth({"min_calls": 3})
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", False, qerr)
    s = mh.state_for("m1", "a")
    check("额度失败不进健康度分母", (s["health_ok"], s["health_total"],
                                     s["health_rate"]) == (1, 1, 100.0), s)
    check("额度失败不进成功率分母", (s["ok"], s["fail"], s["calls"]) == (1, 0, 1), s)
    check("额度失败单独计数", s["quota_fail"] == 1, s)
    check("额度用尽状态标注", s["state"] == "quota_exhausted", s)
    check("额度原因保留", "Token Plan" in (s["reason"] or ""), s)

    # 兜底路径：链首失败时 source=none，resolved 带出的 cid 必须能把额度
    # 状态记到对应模型上，否则状态页会一直显示正常。
    from common import parse_model_ref
    m, cid = parse_model_ref("MiniMax-M3@minimax")
    check("兜底 resolved 解析出真实 cid", (m, cid) == ("MiniMax-M3", "minimax"), (m, cid))
    mh4 = ModelHealth({"min_calls": 3})
    mh4.record_call(m, cid, False, qerr)
    s4 = mh4.state_for(m, cid)
    check("兜底额度失败被标注", s4["state"] == "quota_exhausted", s4)
    check("兜底额度失败不进健康度", s4["health_total"] == 0, s4)

    # 额度恢复：后续调用成功，健康度与成功率都回到正常，无需重置。
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", True)
    s = mh.state_for("m1", "a")
    check("额度恢复后健康度100%", s["health_rate"] == 100.0, s)
    check("额度恢复后成功率100%", s["success_rate"] == 100.0, s)
    check("额度恢复后状态正常", s["state"] == "ok", s)

    # 真实网络失败仍然计入，避免把额度豁免扩大成「失败都不算」。
    mh2 = ModelHealth({"min_calls": 3})
    mh2.record_call("m1", "a", True)
    mh2.record_call("m1", "a", False, "Connection timeout")
    s2 = mh2.state_for("m1", "a")
    check("网络失败仍进健康度", (s2["health_ok"], s2["health_total"]) == (1, 2), s2)
    check("网络失败仍进成功率", (s2["ok"], s2["fail"]) == (1, 1), s2)

    # 极小探测遇到额度错误：状态标注，但健康度不受污染。
    orig = model_health.probe_channel
    model_health.probe_channel = lambda ch: {
        "models": [{"id": "m1", "source": "upstream"}], "note": "", "error": ""}
    class QuotaAdapter(MemAdapter):
        def chat(self, body, stream):
            self.calls += 1
            raise RuntimeError(qerr)
    try:
        a = QuotaAdapter("a")
        pool = make_pool(a)
        holder = [pool]
        mh3 = ModelHealth({"catalog_check": False,
                           "probe": {"enabled": True, "max_tokens": 1}},
                          get_pool=lambda: holder[0],
                          get_config=lambda: {"channels": [{"id": "a"}]})
        pool.model_health = mh3
        mh3.check_all()
        s3 = mh3.state_for("m1", "a")
        check("探测额度失败标注状态", s3["state"] == "quota_exhausted", s3)
        check("探测额度失败不进健康度", s3["health_total"] == 0, s3)
    finally:
        model_health.probe_channel = orig

    # 卡死回归：额度恢复后若没有新真实调用，旧标注/旧探测不能永久钉住状态。
    mh5 = ModelHealth({"min_calls": 3})
    mh5.record_call("m2", "a", False, qerr)
    check("新额度标注生效", mh5.state_for("m2", "a")["state"] == "quota_exhausted",
          mh5.state_for("m2", "a"))
    with mh5._lock:
        mh5._calls[("m2", "a")]["quota_at"] = time.time() - model_health.QUOTA_STATE_TTL - 60
    mh5.judge_all()  # 生产里由定时 check_all 重判
    check("过期标注自动失效", mh5.state_for("m2", "a")["state"] != "quota_exhausted",
          mh5.state_for("m2", "a"))

    mh6 = ModelHealth({"min_calls": 3, "probe": {"enabled": True, "max_tokens": 1}})
    with mh6._lock:
        mh6._probe[("m3", "a")] = {"ok": False, "detail": qerr,
                                   "checked_at": time.time() - model_health.QUOTA_STATE_TTL - 60}
    check("过期探测不触发额度标注",
          mh6.state_for("m3", "a")["state"] != "quota_exhausted",
          mh6.state_for("m3", "a"))

    # 额度标注期间允许探测复核，探测成功即解除（无需等新真实调用）。
    orig = model_health.probe_channel
    model_health.probe_channel = lambda ch: {
        "models": [{"id": "m1", "source": "upstream"}], "error": ""}
    try:
        a = MemAdapter("a")
        pool = make_pool(a)
        holder = [pool]
        mh7 = ModelHealth({"catalog_check": False,
                           "probe": {"enabled": True, "max_tokens": 1}},
                          get_pool=lambda: holder[0],
                          get_config=lambda: {"channels": [{"id": "a"}]})
        pool.model_health = mh7
        mh7.record_call("m1", "a", False, qerr)
        with mh7._lock:
            mh7._probe[("m1", "a")] = {"ok": False, "detail": qerr,
                                       "checked_at": time.time()}
        mh7.check_all(force=True)
        s7 = mh7.state_for("m1", "a")
        check("探测成功解除额度标注", s7["state"] == "ok", s7)
        check("解除后 quota_active 清空", not mh7._calls[("m1", "a")].get("quota_active"),
              mh7._calls[("m1", "a")])
    finally:
        model_health.probe_channel = orig


def test_model_offline():
    print("== M10 模型未就绪 ==")
    oerr = "This model is not ready."
    check("离线错误识别", model_health.is_model_offline(oerr), oerr)
    check("离线错误识别-加载中", model_health.is_model_offline("模型未就绪"))
    check("网络错误不误判", not model_health.is_model_offline("Connection timeout"))
    check("额度错误不误判", not model_health.is_model_offline(
        "已达到 Token Plan 用量上限 (2056)"))

    # 老板现场：4 次成功 + 1 次 not ready，历史成功率 75%，必须判离线。
    mh = ModelHealth({"min_calls": 5})
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", True)
    mh.record_call("m1", "a", False, oerr)
    s = mh.state_for("m1", "a")
    check("离线压过历史成功率", s["state"] == "offline", s)
    check("离线原因保留", "not ready" in (s["reason"] or ""), s)
    check("离线失败不进成功率分母", (s["ok"], s["fail"], s["calls"]) == (4, 0, 4), s)
    check("离线失败不进健康度分母", (s["health_ok"], s["health_total"]) == (4, 4), s)
    check("离线失败单独计数", s["offline_fail"] == 1, s)
    check("离线硬拦截选路", mh.is_model_usable("m1", "a") is False, s)

    # 恢复：下一次成功立即解除标注，无需重置。
    mh.record_call("m1", "a", True)
    s = mh.state_for("m1", "a")
    check("成功后解除离线标注", s["state"] == "ok", s)
    check("恢复后可选路", mh.is_model_usable("m1", "a") is True, s)

    # 卡死回归：没有新调用时旧标注不能永久钉死状态。
    mh2 = ModelHealth({"min_calls": 5})
    mh2.record_call("m2", "a", False, oerr)
    with mh2._lock:
        mh2._calls[("m2", "a")]["offline_at"] = time.time() - model_health.OFFLINE_STATE_TTL - 60
    mh2.judge_all()
    check("过期离线标注失效", mh2.state_for("m2", "a")["state"] != "offline",
          mh2.state_for("m2", "a"))

    # 极小探测报离线也要标注；探测成功解除。
    orig = model_health.probe_channel
    model_health.probe_channel = lambda ch: {
        "models": [{"id": "m1", "source": "upstream"}], "note": "", "error": ""}
    class OfflineAdapter(MemAdapter):
        def __init__(self, cid, fail_msg):
            super().__init__(cid)
            self.fail_msg = fail_msg

        def chat(self, body, stream):
            self.calls += 1
            if self.fail_msg:
                raise RuntimeError(self.fail_msg)
            return ({"choices": [{"message": {"content": "ok"}}]}, body.get("model"),
                    {"prompt_tokens": 1, "completion_tokens": 1})

    try:
        a = OfflineAdapter("a", oerr)
        pool = make_pool(a)
        holder = [pool]
        mh3 = ModelHealth({"catalog_check": False,
                           "probe": {"enabled": True, "max_tokens": 1}},
                          get_pool=lambda: holder[0],
                          get_config=lambda: {"channels": [{"id": "a"}]})
        pool.model_health = mh3
        mh3.check_all(force=True)
        s3 = mh3.state_for("m1", "a")
        check("探测离线标注状态", s3["state"] == "offline", s3)
        check("探测离线不进健康度", s3["health_total"] == 0, s3)

        # 造一条新鲜真实调用：此时探测应被屏蔽（真实调用更可信）。
        with mh3._lock:
            mh3._calls[("m1", "a")] = {
                "ok": 3, "fail": 0, "quota_fail": 0, "offline_fail": 0,
                "last_error": "", "last_latency": 0.0,
                "latency_sum": 0.0, "latency_n": 0,
                "last_call_at": time.time(), "offline_at": 0.0,
                "quota_active": False, "offline_active": False,
            }
            mh3._states[("m1", "a")] = mh3._judge_locked(("m1", "a"))
        before = a.calls
        mh3.check_all()  # 后台轮询：新鲜真实调用屏蔽探测
        check("新鲜真实调用屏蔽探测", a.calls == before, (before, a.calls))
        # 手工检测 force=True 必须真的强制，不能被新鲜调用挡住（2026-12-09）。
        mh3.check_all(force=True)
        check("手工强制探测不被屏蔽", a.calls > before, (before, a.calls))

        # 旧真实调用样本过期后应重新探测（不再被永久屏蔽）。
        with mh3._lock:
            mh3._calls[("m1", "a")]["last_call_at"] = (
                time.time() - model_health.CALL_FRESH_TTL - 60)
        a.fail_msg = ""
        before = a.calls
        mh3.check_all(force=True)
        check("过期真实调用后重新探测", a.calls > before, (before, a.calls))
        s4 = mh3.state_for("m1", "a")
        check("探测成功解除离线", s4["state"] == "ok", s4)
    finally:
        model_health.probe_channel = orig

    # 动态选路：离线进硬门槛沉底。
    from dynamic_rank import SINK_STATES, STATE_LABEL
    check("离线进选路硬门槛", "offline" in SINK_STATES, SINK_STATES)
    check("离线选路有标签", "offline" in STATE_LABEL, STATE_LABEL)


def test_fresh_call_overrides_stale_quota_probe():
    """探测报 2056 后又成功调用：状态必须回到 ok（2026-12-09 卡死回归）。"""
    qerr = "已达到 Token Plan 用量上限：请升级 Token Plan 套餐或购买积分补充用量。 (2056)"
    mh = ModelHealth({"min_calls": 3, "probe": {"enabled": True, "max_tokens": 1}})
    with mh._lock:
        mh._probe[("MiniMax-M3", "minimax")] = {
            "ok": False, "detail": qerr, "checked_at": time.time(), "latency": None}
    mh.judge_all()
    # 没有真实调用：探测的额度失败独立生效。
    s0 = mh.state_for("MiniMax-M3", "minimax")
    check("新鲜额度探测无调用时标注", s0["state"] == "quota_exhausted", s0)

    # 之后真实调用成功：check_all 也已跳过探测，判定必须同口径让探测失效。
    for _ in range(3):
        mh.record_call("MiniMax-M3", "minimax", True, latency=2.0)
    s1 = mh.state_for("MiniMax-M3", "minimax")
    check("成功调用压过旧额度探测", s1["state"] == "ok", s1)
    check("真实成功率不受污染", s1["success_rate"] == 100.0, s1)

    # 反向对照：真实调用过期后旧探测重新生效，守卫不是无脑放行。
    with mh._lock:
        mh._calls[("MiniMax-M3", "minimax")]["last_call_at"] = (
            time.time() - model_health.CALL_FRESH_TTL - 60)
    mh.judge_all()
    s2 = mh.state_for("MiniMax-M3", "minimax")
    check("调用过期后额度探测重新生效", s2["state"] == "quota_exhausted", s2)


def test_virtual_pool_candidates_detected():
    """虚拟池候选（不在默认资源池）必须纳入模型可用性检测。"""
    print("== M11 虚拟池候选纳入检测 ==")
    orig = model_health.probe_channel
    model_health.probe_channel = lambda ch: {
        "models": [{"id": "m1", "source": "upstream"},
                   {"id": "m2", "source": "upstream"}], "note": "", "error": ""}
    try:
        a = MemAdapter("a")
        pool = ChannelPool(
            [a], model_pool=[{"id": "m1", "providers": [a.cid], "enabled": True}],
            auto_router_config={"enabled": False},
            auto_pools_config=[{"enabled": True, "id": "coding-plan",
                                "strategy": "priority",
                                "candidates": [{"model": "m2", "providers": [a.cid]}]}])
        holder = [pool]
        mh = ModelHealth({"catalog_check": True, "probe": {"enabled": False}},
                         get_pool=lambda: holder[0],
                         get_config=lambda: {"channels": [{"id": a.cid, "kind": "official"}]})
        pool.model_health = mh
        rows = mh.check_all(force=True)
        check("虚拟池候选模型被检测", any(r.get("model") == "m2" for r in rows), rows)
        s = mh.state_for("m2", a.cid)
        check("虚拟池候选状态不是未检测", s["state"] != "unverified", s)
        check("重复模型只检测一次",
              len([r for r in rows if r.get("model") == "m2" and r.get("cid") == a.cid]) == 1,
              rows)
    finally:
        model_health.probe_channel = orig


if __name__ == "__main__":
    test_config()
    test_calls()
    test_catalog()
    test_probe()
    test_catalog_present_but_probe_failed()
    test_latency()
    test_quiet_and_reset()
    test_quota_exhausted_not_counted()
    test_fresh_call_overrides_stale_quota_probe()
    test_model_offline()
    test_virtual_pool_candidates_detected()
    test_usable_and_pool()
    test_api_and_wiring()
    print("\n最终 %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(0 if FAIL == 0 else 1)
