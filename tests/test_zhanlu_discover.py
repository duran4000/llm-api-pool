# -*- coding: utf-8 -*-
"""zhanlu 动态模型发现测试：网关新上线模型（如 moma/kimi-k3.1-pro）无需改静态表。

覆盖：
  - ZhanluAdapter 从 /gateway/v1/model/info 元数据发现 moma/*（排除 moma/auto）
  - 配置 model_table 优先，新模型追加在后
  - _resolve / supports_model / list_models / chat 都能用新模型
  - ZhanluKiloAdapter 只读已缓存 _meta，不因探测懒启动 zl serve
  - model_probe.probe_zhanlu_direct / probe_zhanlu_kilo / probe_channel 并入发现条目
"""
import json
import os
import sys

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app")
sys.path.insert(0, APP)
sys.path.insert(0, os.path.join(APP, "adapters"))

import adapters.zhanlu as zmod  # noqa: E402
import adapters.zhanlu_kilo as kmod  # noqa: E402
import model_probe  # noqa: E402

PASS, FAIL = [], []


def check(name, cond, extra=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + ((" | " + str(extra)) if extra else ""))


META = {"data": [
    {"model_name": "moma/auto",
     "model_info": {"limit": {"context": 0, "output": 0},
                    "modalities": {"input": ["text"]}}},
    {"model_name": "moma/deepseek-v4.1-flash",
     "model_info": {"limit": {"context": 1048576, "output": 65536},
                    "modalities": {"input": ["text", "image"]}}},
    {"model_name": "moma/glm-5.3",
     "model_info": {"limit": {"context": 1048576, "output": 131072},
                    "modalities": {"input": ["text"]}}},
    {"model_name": "moma/kimi-k3.1-pro",
     "model_info": {"limit": {"context": 1048576, "output": 65536},
                    "modalities": {"input": ["text", "image"]}}},
    {"model_name": "other/qwen-x",
     "model_info": {"limit": {"context": 32768, "output": 4096},
                    "modalities": {"input": ["text"]}}},
]}


class FakeAuth(object):
    def auth_headers(self, method, url):
        return {"Authorization": "DPoP fake", "DPoP": "p", "X-ZL-Credential-ID": "official"}

    def model_gateway(self):
        return "https://gw.test/api/query/aigateway"


class FakeResp(object):
    def __init__(self, body, status=200):
        self._body = body if isinstance(body, bytes) else body.encode("utf-8")
        self.status_code = status
        self._pos = 0

    def read(self, n=-1):
        if n is None or n < 0:
            out, self._pos = self._body[self._pos:], len(self._body)
            return out
        out = self._body[self._pos:self._pos + n]
        self._pos += len(out)
        return out

    def close(self):
        pass


def make_direct(post_fn=None, meta=META):
    def http_get(url, headers, timeout):
        return FakeResp(json.dumps(meta))
    a = zmod.ZhanluAdapter("zhanlu", "直连", priority=9,
                           http_post=post_fn or (lambda *x: None),
                           http_get=http_get)
    a._auth = FakeAuth()
    return a


def t_direct():
    print("== 直连：元数据发现 ==")
    a = make_direct()
    meta = a.provider_meta()
    check("元数据含新模型", "moma/kimi-k3.1-pro" in meta, list(meta))
    disc = a.discovered_models()
    check("发现短名", disc.get("kimi-k3.1-pro") == "moma/kimi-k3.1-pro", disc)
    check("排除 moma/auto", "auto" not in disc, disc)
    check("排除非 moma 前缀", "qwen-x" not in disc and "qwen-x" not in
          [v for v in disc.values()], disc)
    table = a.full_model_table()
    check("配置表在前", list(table)[:5] == list(zmod.DEFAULT_MODELS)
          or all(k in table for k in zmod.DEFAULT_MODELS), list(table))
    check("新模型并入表", table.get("kimi-k3.1-pro") == "moma/kimi-k3.1-pro", table)
    check("_resolve 短名", a._resolve("kimi-k3.1-pro") ==
          ("kimi-k3.1-pro", "moma/kimi-k3.1-pro"), a._resolve("kimi-k3.1-pro"))
    check("_resolve 全名", a._resolve("moma/kimi-k3.1-pro")[1] == "moma/kimi-k3.1-pro")
    check("supports_model 新模型", a.supports_model("kimi-k3.1-pro"))
    ids = {m["id"]: m["context_length"] for m in a.list_models()}
    check("list_models 含新模型", ids.get("kimi-k3.1-pro") == 1048576, ids)
    check("静态 5 个仍在", all(k in ids for k in zmod.DEFAULT_MODELS), ids)

    seen = {}

    def post(url, headers, payload, stream, timeout):
        seen["payload"] = payload
        return FakeResp(json.dumps({
            "choices": [{"message": {"content": "ok"}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1}}))

    b = make_direct(post)
    b.provider_meta()  # 预热元数据（启动时由 app.py 后台线程完成）
    out, model, usage = b.chat({"model": "kimi-k3.1-pro",
                                "messages": [{"role": "user", "content": "hi"}]},
                               stream=False)
    check("chat 新模型映射到上游 ID", seen["payload"]["model"] == "moma/kimi-k3.1-pro",
          seen.get("payload"))
    check("chat 回吐裸模型名", model == "kimi-k3.1-pro", model)


def t_direct_meta_fail():
    print("== 直连：元数据失败不挡路 ==")

    def bad_get(url, headers, timeout):
        return FakeResp("{}", 500)

    def boom(*x):
        raise OSError("down")

    for label, getter in (("500", bad_get), ("异常", boom)):
        a = zmod.ZhanluAdapter("zhanlu", "直连", priority=9,
                               http_post=lambda *x: None, http_get=getter)
        a._auth = FakeAuth()
        check("%s 发现为空" % label, a.discovered_models() == {})
        ids = [m["id"] for m in a.list_models()]
        check("%s 列表仍 5 个" % label, len(ids) == 5 and "kimi-k3.1-pro" not in ids, ids)
        check("%s 静态模型仍可解析" % label, a._resolve("glm-5.3")[1] == "moma/glm-5.3")


def t_kilo_cache_only():
    print("== Kilo：只读已缓存元数据，不懒启动 ==")
    a = kmod.ZhanluKiloAdapter.from_config("zl", {
        "name": "t", "zl_path": "/nonexistent/zl.exe"})
    called = {"meta": 0}
    orig = a.provider_meta

    def spy(*x, **kw):
        called["meta"] += 1
        return orig(*x, **kw)
    a.provider_meta = spy
    # 未起 serve、未缓存元数据：发现必须为空且不调用 provider_meta
    check("未缓存时不启动", a.discovered_models(fetch=False) == {} and called["meta"] == 0,
          called)
    ids = [m["id"] for m in a.list_models()]
    check("list_models 仍 5 个（provider_meta 失败降级）", len(ids) == 5, ids)
    # 预置缓存元数据（模拟 zl serve /provider 已返回）
    a._meta = {
        "moma/kimi-k3.1-pro": {"context": 1048576, "output": 65536,
                                "input": {"text": True, "image": True}},
        "moma/glm-5.3": {"context": 1048576, "output": 131072,
                         "input": {"text": True}},
        "moma/auto": {"context": 0, "output": 0, "input": {"text": True}},
    }
    disc = a.discovered_models(fetch=False)
    check("缓存发现新模型", disc.get("kimi-k3.1-pro") == "moma/kimi-k3.1-pro", disc)
    check("缓存排除 auto", "auto" not in disc, disc)
    check("缓存后 _resolve 新模型",
          a._resolve("kimi-k3.1-pro") == ("kimi-k3.1-pro", "moma/kimi-k3.1-pro"))
    table = a.full_model_table(fetch=False)
    check("full_model_table 并入", table.get("kimi-k3.1-pro") == "moma/kimi-k3.1-pro", table)


def t_probe_direct():
    print("== 探测：直连并入发现条目 ==")
    ch = {"id": "zhanlu", "kind": "zhanlu",
          "models": {"deepseek-v4.1-flash": "moma/deepseek-v4.1-flash"}}

    class StubDirect(object):
        def __init__(self):
            self._meta = {
                "moma/kimi-k3.1-pro": {"context": 1048576, "output": 65536,
                                        "input": {"text": True, "image": True}},
                "moma/auto": {"context": 0, "output": 0, "input": {"text": True}},
            }

        def provider_meta(self, *a, **kw):
            return self._meta

        def discovered_models(self, fetch=True):
            # 与真实适配器同口径
            out = {}
            for mid in self._meta:
                if not isinstance(mid, str) or "/" not in mid:
                    continue
                short = mid.split("/", 1)[1]
                if short and short != "auto":
                    out[short] = mid
            return out

    adapter = StubDirect()
    r = model_probe.probe_channel(ch, adapter=adapter)
    by_id = {m["id"]: m for m in r["models"]}
    check("探测含新模型", "kimi-k3.1-pro" in by_id, list(by_id))
    km = by_id.get("kimi-k3.1-pro") or {}
    check("新模型窗口", km.get("context_length") == 1048576, km)
    check("新模型 source", km.get("source") == "provider-meta", km)
    check("新模型 discovered 标记", km.get("discovered") is True, km)
    check("新模型 desc 含模态", "text/image" in (km.get("desc") or ""), km)
    check("auto 未混入", "auto" not in by_id, list(by_id))
    check("静态模型保留", by_id.get("deepseek-v4.1-flash", {}).get("source") == "config",
          by_id.get("deepseek-v4.1-flash"))
    check("note 说明发现", "新模型" in (r.get("note") or ""), r.get("note"))

    # 不传适配器：退回旧行为（仅静态表，source=config）
    r2 = model_probe.probe_channel(ch)
    ids2 = {m["id"] for m in r2["models"]}
    check("不传适配器仍 5 个", len(ids2) == 5 and "kimi-k3.1-pro" not in ids2, ids2)

    # 失败降级：provider_meta 抛错 -> 仍返回静态清单
    class BoomDirect(object):
        def provider_meta(self, *a, **kw):
            raise RuntimeError("down")

        def discovered_models(self, fetch=True):
            raise RuntimeError("down")

    r3 = model_probe.probe_channel(ch, adapter=BoomDirect())
    check("发现异常仍返回静态清单", len(r3["models"]) == 5, len(r3["models"]))

    # fetch_meta=False 只读缓存：不调用 provider_meta
    calls = {"meta": 0}

    class CacheOnlyDirect(object):
        _meta = {"moma/kimi-k3.1-pro": {"context": 1048576, "output": 1,
                                        "input": {"text": True}}}

        def provider_meta(self, *a, **kw):
            calls["meta"] += 1
            return self._meta

        def discovered_models(self, fetch=True):
            return {"kimi-k3.1-pro": "moma/kimi-k3.1-pro"}

    r4 = model_probe.probe_channel(ch, adapter=CacheOnlyDirect(), fetch_meta=False)
    check("fetch_meta=False 不刷元数据", calls["meta"] == 0, calls)
    check("fetch_meta=False 仍能发现缓存模型",
          "kimi-k3.1-pro" in {m["id"] for m in r4["models"]}, r4["models"])


def t_probe_kilo():
    print("== 探测：Kilo 不懒启动、有缓存才并入 ==")

    class NotStartedKilo(object):
        _meta = None

        def _proc_alive(self):
            return False

        def provider_meta(self, *a, **kw):
            raise AssertionError("探测不得为未启动通道拉起 zl serve")

        def discovered_models(self, fetch=False):
            return {}

    ch = {"id": "zhanlu-kilo", "kind": "zhanlu_kilo"}
    r = model_probe.probe_channel(ch, adapter=NotStartedKilo())
    check("未启动 Kilo 返回内置 5 个", len(r["models"]) == 5, len(r["models"]))

    class CachedKilo(object):
        _meta = {"moma/kimi-k3.1-pro": {"context": 1048576, "output": 65536,
                                        "input": {"text": True, "image": True}},
                 "moma/auto": {"context": 0, "output": 0, "input": {"text": True}}}

        def _proc_alive(self):
            return True

        def provider_meta(self, *a, **kw):
            return self._meta

        def discovered_models(self, fetch=False):
            return {"kimi-k3.1-pro": "moma/kimi-k3.1-pro"}

    r2 = model_probe.probe_channel(ch, adapter=CachedKilo())
    ids = {m["id"]: m for m in r2["models"]}
    check("Kilo 发现并入", ids.get("kimi-k3.1-pro", {}).get("source") == "provider-meta", ids)
    check("Kilo 新模型窗口", ids.get("kimi-k3.1-pro", {}).get("context_length") == 1048576,
          ids.get("kimi-k3.1-pro"))
    check("Kilo builtin 仍 5 个",
          sum(1 for m in r2["models"] if m.get("source") == "builtin") == 5,
          [m["source"] for m in r2["models"]])


def t_source_checks():
    print("== 调用点接线（源码断言）==")
    root = os.path.dirname(APP)
    ar = open(os.path.join(APP, "admin_routes.py"), encoding="utf-8").read()
    check("admin_probe_models 传 adapter",
          "result = probe_channel(ch, adapter=adapter)" in ar)
    mh = open(os.path.join(APP, "model_health.py"), encoding="utf-8").read()
    check("model_health 传 adapter 且不刷网",
          "probe_channel(ch, adapter=adapter, fetch_meta=False)" in mh)
    check("model_health 兼容单参探测函数",
          "except TypeError:" in mh and "r = probe_channel(ch) or {}" in mh)
    mp = open(os.path.join(APP, "model_probe.py"), encoding="utf-8").read()
    check("probe_channel 支持 adapter 参数", "def probe_channel(ch, adapter=None" in mp)


def main():
    t_direct()
    t_direct_meta_fail()
    t_kilo_cache_only()
    t_probe_direct()
    t_probe_kilo()
    t_source_checks()
    print("\nTOTAL PASS=%d FAIL=%d" % (len(PASS), len(FAIL)))
    if FAIL:
        print("FAILED:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
