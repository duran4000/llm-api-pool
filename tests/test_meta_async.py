# -*- coding: utf-8 -*-
"""元数据缓存过期时绝不阻塞 /healthz→list_models 与请求主链→supports_model。

2026-12-30 托盘自愈重启的第二个根因：zhanlu / zhanlu_kilo 的 provider_meta
缓存 3600s 过期后，在 healthz 和请求主链上同步做 20s HTTP，把 healthz 卡到
超时，托盘 should_heal 判「已停止」重启服务。本测试用慢 HTTP 夹具锁住退化。
"""
import json
import sys
import threading
import time

sys.path.insert(0, "app")
from adapters import zhanlu as zmod
from adapters import zhanlu_kilo as kmod

PASS = 0
FAIL = 0


def check(label, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("PASS", label)
    else:
        FAIL += 1
        print("FAIL", label, detail)


class FakeAuth:
    def model_gateway(self):
        return "https://example.invalid"

    def auth_headers(self, method, url):
        return {}


class FakeResp:
    def __init__(self, text, status=200):
        self.text = text
        self.status_code = status

    def read(self):
        return self.text.encode("utf-8")

    def close(self):
        pass


def _meta_json(model):
    return json.dumps({"data": [{
        "model_name": "moma/" + model,
        "model_info": {"limit": {"context": 1048576, "output": 65536},
                       "modalities": {"input": {"text": True}}},
    }]})


def t_direct():
    print("== 直连：过期刷新不阻塞 healthz/请求主链 ==")
    delay = {"s": 0.35, "calls": 0}
    finished = threading.Event()

    def slow_get(url, headers, timeout):
        delay["calls"] += 1
        time.sleep(delay["s"])
        finished.set()
        return FakeResp(_meta_json("kimi-k3.1-pro"))

    a = zmod.ZhanluAdapter("zhanlu", "直连", http_post=lambda *x: None,
                           http_get=slow_get)
    a._auth = FakeAuth()
    delay["s"] = 0.0
    a.provider_meta()  # 同步预热：缓存旧模型
    check("同步预热拉到新模型", "kimi-k3.1-pro" in a.full_model_table(fetch=False))
    delay["s"] = 0.35
    finished.clear()
    a._meta_ts = time.time() - 7200  # 模拟 1 小时缓存到期

    t0 = time.perf_counter()
    ids = [m["id"] for m in a.list_models()]
    dt = time.perf_counter() - t0
    check("list_models 立即返回", dt < 0.1, "%.3fs" % dt)
    check("旧缓存不丢静态模型", "glm-5.3" in ids)

    t0 = time.perf_counter()
    ok = a.supports_model("glm-5.3")
    dt2 = time.perf_counter() - t0
    check("supports_model 立即返回", ok and dt2 < 0.1, "%.3fs" % dt2)

    # 后台刷新进行中，_meta_lock 不被持有：缓存读取仍即时
    t0 = time.perf_counter()
    _ = a.provider_meta(async_refresh=True)
    check("刷新期间不争缓存锁", time.perf_counter() - t0 < 0.05)

    check("后台线程完成", finished.wait(3.0))
    time.sleep(0.05)
    check("刷新后新模型可见", a.supports_model("kimi-k3.1-pro"))
    check("只刷新一次", delay["calls"] == 2, delay["calls"])


def t_kilo():
    print("== Kilo：过期刷新不阻塞 healthz ==")
    delay = {"s": 0.35, "calls": 0}
    finished = threading.Event()

    a = kmod.ZhanluKiloAdapter.from_config("zl", {
        "name": "t", "zl_path": "/nonexistent/zl.exe"})
    rows = [{"id": "zhanlu", "models": {
        "moma/kimi-k3.1-pro": {"limit": {"context": 1048576, "output": 65536},
                               "capabilities": {"input": {"text": True}}}}}]

    def fake_request(method, path, auth=None, base=None, timeout=None):
        delay["calls"] += 1
        time.sleep(delay["s"])
        finished.set()
        return {"all": rows}

    a._ensure_server = lambda: ("http://127.0.0.1:1", {})
    a._request = fake_request
    delay["s"] = 0.0
    a.provider_meta()
    delay["s"] = 0.35
    finished.clear()
    a._meta_ts = time.time() - 7200

    t0 = time.perf_counter()
    ids = [m["id"] for m in a.list_models()]
    dt = time.perf_counter() - t0
    check("list_models 立即返回", dt < 0.1, "%.3fs" % dt)
    check("旧缓存不丢静态模型", "glm-5.3" in ids)

    check("后台线程完成", finished.wait(3.0))
    time.sleep(0.05)
    table = a.full_model_table(fetch=False)
    check("刷新后新模型可见", "kimi-k3.1-pro" in table, list(table))
    check("只刷新一次", delay["calls"] == 2, delay["calls"])


def main():
    t_direct()
    t_kilo()
    print("TOTAL PASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
