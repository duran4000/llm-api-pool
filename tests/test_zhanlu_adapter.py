# -*- coding: utf-8 -*-
"""zhanlu 直连适配器测试：注入假鉴权/假 HTTP，不触网、不用真实 token。"""
import json
import os
import sys

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app")
sys.path.insert(0, APP)

import adapters.zhanlu as zmod  # noqa: E402
from base import UPSTREAM_REJECTED, UPSTREAM_UNAVAILABLE  # noqa: E402

PASS, FAIL = [], []


def check(name, cond, extra=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + ((" | " + str(extra)) if extra else ""))


class FakeAuth(object):
    def __init__(self, gateway):
        self._gateway = gateway
        self.calls = []

    def auth_headers(self, method, url):
        self.calls.append((method, url))
        return {"Authorization": "DPoP fake", "DPoP": "fake.proof.sig",
                "X-ZL-Credential-ID": "official"}

    def model_gateway(self):
        return self._gateway


class FakeResp(object):
    def __init__(self, body, status=200):
        self._body = body if isinstance(body, bytes) else body.encode("utf-8")
        self.status_code = status
        self.closed = False
        self._pos = 0

    def read(self, n=-1):
        if n is None or n < 0:
            out, self._pos = self._body[self._pos:], len(self._body)
            return out
        out = self._body[self._pos:self._pos + n]
        self._pos += len(out)
        return out  # 读空后返回 b''，与 urllib 一致，生成器据此结束

    def json(self):
        return json.loads(self._body.decode("utf-8"))

    def close(self):
        self.closed = True


def make_adapter(post_fn, gateway="https://gw.test/api/query/aigateway"):
    def _no_meta(url, headers, timeout):
        return FakeResp(json.dumps({"data": []}))
    a = zmod.ZhanluAdapter("zhanlu", "直连", priority=9, http_post=post_fn,
                           http_get=_no_meta)
    a._auth = FakeAuth(gateway)
    return a


def t_map():
    print("== 模型映射（路由层传裸名）==")
    a = make_adapter(lambda *x: None)
    check("短名→上游 modelID", a._resolve("deepseek-v4.1-flash")[1] ==
          "moma/deepseek-v4.1-flash")
    check("上游 modelID 也认", a._resolve("moma/glm-5.3")[1] == "moma/glm-5.3")
    check("未知模型不支持", not a.supports_model("no-such-model"))
    ids = [m["id"] for m in a.list_models()]
    check("模型表 5 个", len(ids) == 5 and "deepseek-v4.1-flash" in ids)


def t_nonstream():
    print("== 非流式 ==")
    body = {"id": "c1", "choices": [{"message": {"content": "你好"}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 3}}
    seen = {}

    def post(url, headers, payload, stream, timeout):
        seen.update(url=url, headers=headers, payload=payload, stream=stream)
        return FakeResp(json.dumps(body))

    a = make_adapter(post)
    out, model, usage = a.chat(
        {"model": "deepseek-v4.1-flash", "messages": [{"role": "user", "content": "hi"}]},
        stream=False)
    check("响应原样回吐", out["choices"][0]["message"]["content"] == "你好")
    check("模型名保持裸名", model == "deepseek-v4.1-flash")
    check("usage 提取", usage["prompt_tokens"] == 10 and usage["completion_tokens"] == 3)
    check("URL 正确", seen["url"].endswith("/v1/chat/completions"))
    check("带 DPoP 头", seen["headers"]["DPoP"] == "fake.proof.sig")
    check("stream=false 透传", seen["payload"]["stream"] is False)
    check("model 改写为上游 ID",
          seen["payload"]["model"] == "moma/deepseek-v4.1-flash")


def t_stream():
    print("== 流式 SSE ==")
    sse = (
        'data: {"choices":[{"delta":{"content":"你"}}]}\n\n'
        'data: {"choices":[{"delta":{"content":"好"}}]}\n\n'
        'data: [DONE]\n\n'
    ).encode("utf-8")
    seen = {}

    def post(url, headers, payload, stream, timeout):
        seen["stream"] = stream
        return FakeResp(sse)

    a = make_adapter(post)
    gen, model, usage = a.chat(
        {"model": "glm-5.3", "messages": [{"role": "user", "content": "hi"}], "stream": True},
        stream=True)
    chunks = []
    for c in gen:
        chunks.append(c)
    joined = b"".join(chunks).decode("utf-8")
    check("SSE 原样透传含 DONE", "data: [DONE]" in joined)
    check("正文未丢", '"content":"你"' in joined and '"content":"好"' in joined)
    check("stream=true 透传", seen["stream"] is True)
    check("流式 usage 空", usage == {})


def t_errors():
    print("== 错误分类 ==")

    def post400(*a):
        return FakeResp(json.dumps({"error": {"message": "bad"}}), status=400)

    a = make_adapter(post400)
    try:
        a.chat({"model": "glm-5.3", "messages": []}, stream=False)
        check("400 抛错", False)
    except Exception as e:
        check("400 → REJECTED", getattr(e, "kind", None) == UPSTREAM_REJECTED,
              getattr(e, "kind", None))

    def post500(*a):
        return FakeResp(json.dumps({"error": {"message": "oops"}}), status=500)

    a = make_adapter(post500)
    try:
        a.chat({"model": "glm-5.3", "messages": []}, stream=False)
        check("500 抛错", False)
    except Exception as e:
        check("500 → UNAVAILABLE", getattr(e, "kind", None) == UPSTREAM_UNAVAILABLE,
              getattr(e, "kind", None))


def t_no_leak():
    print("== 请求头不进错误 ==")
    src = open(os.path.join(APP, "adapters", "zhanlu.py"), encoding="utf-8").read()
    line = [l for l in src.splitlines() if "湛卢直连请求失败" in l]
    check("错误信息行不含 headers", bool(line) and all("headers" not in l for l in line), line)


META = {"data": [
    {"model_name": "moma/deepseek-v4.1-flash",
     "model_info": {"limit": {"context": 1048576, "output": 65536},
                    "modalities": {"input": ["text", "image"]}}},
    {"model_name": "moma/qwen3.6-35b-a3b",
     "model_info": {"limit": {"context": 262144, "output": 65536},
                    "modalities": {"input": ["text"]}}},
]}


def t_meta():
    print("== 官方模型元数据 ==")
    calls = {"n": 0}

    def get(url, headers, timeout):
        calls["n"] += 1
        calls["url"] = url
        calls["hdrs"] = headers
        return FakeResp(json.dumps(META))

    a = zmod.ZhanluAdapter("zhanlu", "直连", priority=9, http_get=get)
    a._auth = FakeAuth("https://gw.test/api/query/aigateway")
    info = a.meta_for("deepseek-v4.1-flash")
    check("元数据读到 context", bool(info) and info["context"] == 1048576, info)
    check("元数据读到 output", bool(info) and info["output"] == 65536, info)
    check("输入模态解析", bool(info) and info["input"]["image"]
          and info["input"]["text"] and not info["input"]["audio"], info)
    check("端点正确", calls.get("url", "").endswith("/gateway/v1/model/info"), calls)
    check("GET 带 DPoP 头", calls.get("hdrs", {}).get("DPoP") == "fake.proof.sig", calls)
    q = a.meta_for("qwen3.6-35b-a3b")
    check("缓存命中不重发", calls["n"] == 1, calls)
    check("qwen 窗口 262144", bool(q) and q["context"] == 262144, q)
    check("未知模型 None", a.meta_for("no-such") is None)
    ctxs = {m["id"]: m["context_length"] for m in a.list_models()}
    check("列表窗口用官方元数据", ctxs.get("qwen3.6-35b-a3b") == 262144, ctxs)
    check("无元数据模型回退默认", ctxs.get("glm-5.3") == zmod._CONTEXT_DEFAULT, ctxs)


def t_meta_fail():
    print("== 元数据失败降级 ==")

    def bad_get(url, headers, timeout):
        return FakeResp("{}", 500)

    a = zmod.ZhanluAdapter("zhanlu", "直连", priority=9, http_get=bad_get)
    a._auth = FakeAuth("https://gw.test/api/query/aigateway")
    check("500 返回空且不抛", a.provider_meta() == {})

    def boom(*x):
        raise OSError("down")

    b = zmod.ZhanluAdapter("zhanlu", "直连", priority=9, http_get=boom)
    b._auth = FakeAuth("https://gw.test/api/query/aigateway")
    check("异常降级为空", b.meta_for("glm-5.3") is None)
    ids = [m["id"] for m in b.list_models()]
    check("降级后列表仍可用", len(ids) == 5, ids)


def t_null_body():
    print("== 200 + null 响应体 ==")

    def post_null(*a):
        return FakeResp("null")

    def post_empty(*a):
        return FakeResp("")

    a = make_adapter(post_null)
    try:
        a.chat({"model": "deepseek-v4.1-flash", "messages": []}, stream=False)
        check("null 响应抛错", False)
    except Exception as e:
        check("200+null → REJECTED", getattr(e, "kind", None) == UPSTREAM_REJECTED,
              getattr(e, "kind", None))
        check("null 错误信息含提示", "不支持" in str(e) or "拒绝" in str(e), str(e))

    b = make_adapter(post_empty)
    try:
        b.chat({"model": "deepseek-v4.1-flash", "messages": []}, stream=False)
        check("空响应抛错", False)
    except Exception as e:
        check("200+空体 → REJECTED", getattr(e, "kind", None) == UPSTREAM_REJECTED,
              getattr(e, "kind", None))


def main():
    t_map()
    t_nonstream()
    t_stream()
    t_errors()
    t_no_leak()
    t_meta()
    t_meta_fail()
    t_null_body()
    print("\nTOTAL PASS=%d FAIL=%d" % (len(PASS), len(FAIL)))
    if FAIL:
        print("FAILED:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
