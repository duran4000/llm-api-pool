"""上下文窗口实测：报错解析、mobilework 直连、official 流式早断、配置字段保留。"""
import io
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))

import context_probe as cp  # noqa: E402
from config_editor import validate_config  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        print("FAIL:", name, extra)


def test_extract():
    print("== 报错文本解析 ==")
    s = ("preflight rejected: estimated 38 prompt tokens exceeds the model's "
         "maximum safe input of 0 tokens (context 389120, max_tokens 2000000)")
    check("MobileWork preflight", cp.extract_context(s) == 389120, cp.extract_context(s))
    check("OpenAI 口径", cp.extract_context(
        "This model's maximum context length is 1048576 tokens, you requested 2 tokens") == 1048576)
    check("context_length 写法", cp.extract_context(
        "context_length_exceeded: context length 196608 exceeded") == 196608)
    check("中文报错", cp.extract_context("上下文长度为 32768，请求超限") == 32768)
    check("只有 max_tokens 不算", cp.extract_context(
        "max_tokens 2000000 exceeds maximum output tokens 131072") is None)
    check("太小的数字不算", cp.extract_context("context 5 tokens") is None)
    check("字节串", cp.extract_context(b"context 389120, max_tokens 10") == 389120)
    check("上限兜底解析", cp.extract_token_cap(
        "max_tokens should be less than 131072") == 131072)


class FakeMW:
    kind = "mobilework"
    cid = "mw"
    upstream_api_key = "proxy"

    def __init__(self, table=True, ctx=389120):
        self.table = table
        self.ctx = ctx
        self.sent = None

    def _resolve(self, model):
        if not self.table:
            return None
        return "http://127.0.0.1:11911/p/moma-dsv4-1-flash/chat/completions", "dsv41", model, self.ctx


def fake_http_error(body):
    return urllib.error.HTTPError("http://x", 400, "Bad Request", {},
                                  io.BytesIO(body.encode("utf-8")))


def test_mobilework():
    print("== MobileWork 直连 ==")
    orig = urllib.request.urlopen
    adapter = FakeMW()
    bodies = []
    try:
        def fake_urlopen(req, timeout=None):
            bodies.append((req.full_url, json.loads(req.data.decode("utf-8")), timeout))
            raise fake_http_error(
                "preflight rejected: estimated 38 prompt tokens exceeds maximum "
                "safe input of 0 tokens (context 389120, max_tokens 2000000)")
        urllib.request.urlopen = fake_urlopen
        r = cp.measure_context(adapter, "dsv4.1-flash")
        check("实测拿到窗口", r["ok"] and r["context"] == 389120, r)
        check("走 preflight", r["method"] == "preflight", r)
        check("绕过适配器钳制", bodies[0][1]["max_tokens"] == cp.PROBE_MAX_TOKENS, bodies)
        check("上游模型名已映射", bodies[0][1]["model"] == "dsv41", bodies)

        bodies.clear()
        def fake_200(req, timeout=None):
            bodies.append(json.loads(req.data.decode("utf-8")))
            class Resp:
                def read(self, n):
                    return b'{"ok":true}'
                def close(self):
                    pass
            return Resp()
        urllib.request.urlopen = fake_200
        r = cp.measure_context(adapter, "dsv4.1-flash")
        check("200 且未披露=未测出", not r["ok"] and r["context"] is None, r)

        urllib.request.urlopen = lambda req, timeout=None: (_ for _ in ()).throw(
            fake_http_error("max_tokens 2000000 exceeds maximum output tokens 131072"))
        r = cp.measure_context(FakeMW(), "dsv4.1-flash")
        check("只报输出上限时未测出", not r["ok"], r)

        r = cp.measure_context(FakeMW(table=False), "unknown")
        check("未知模型不请求", not r["ok"] and "模型表" in r["detail"], r)
    finally:
        urllib.request.urlopen = orig


class FakeResp:
    def __init__(self, status, chunks):
        self.status_code = status
        self._chunks = chunks
        self.closed = False

    def iter_content(self, chunk_size=None):
        yield from self._chunks

    def close(self):
        self.closed = True


class FakeSession:
    def __init__(self, resp):
        self.resp = resp
        self.sent = []

    def post(self, url, headers=None, json=None, timeout=None, stream=False):
        self.sent.append((json, headers, timeout, stream))
        return self.resp


class FakeOfficial:
    kind = "official"
    cid = "minimax"
    api_key = "sk-fake"
    chat_url = "http://x/v1/chat/completions"

    def __init__(self, resp):
        self.session = FakeSession(resp)

    def _session(self):
        return self.session

    def _headers(self):
        return {"Authorization": "Bearer sk-fake"}


def test_official():
    print("== OpenAI 兼容端点 ==")
    r = cp.measure_context(FakeOfficial(FakeResp(
        400, [b'{"error":{"message":"maximum context length is 1048576 tokens"}}'])), "MiniMax-M3")
    check("报错里取到窗口", r["ok"] and r["context"] == 1048576, r)

    resp = FakeResp(200, [b'data: {"choices":[]}\n\n', b"more"])
    adapter = FakeOfficial(resp)
    r = cp.measure_context(adapter, "MiniMax-M3")
    check("200 未披露=未测出", not r["ok"], r)
    check("首块后关闭流", resp.closed, resp)
    sent = adapter.session.sent[0]
    check("使用流式", sent[0]["stream"] is True and sent[3] is True, sent)
    check("超大 max_tokens", sent[0]["max_tokens"] == cp.PROBE_MAX_TOKENS, sent)

    cap_resp = FakeResp(400, [b'{"error":{"message":"max_tokens exceeds 131072"}}'])
    cap_resp2 = FakeResp(400, [b'{"error":{"message":"context 196608, max_tokens 131073"}}'])
    adapter = FakeOfficial(cap_resp)
    adapter.session.resp_iter = None
    session = adapter.session
    orig_post = session.post
    seq = [cap_resp, cap_resp2]
    def post_twice(*a, **kw):
        return seq.pop(0)
    session.post = post_twice
    r = cp.measure_context(adapter, "MiniMax-M3")
    check("输出上限后重试拿到窗口", r["ok"] and r["context"] == 196608, r)
    session.post = orig_post

    # JSON 里的 > 是 \u003e，里面的 003 会干扰纯文本正则；必须先解码再解析。
    escaped = FakeOfficial(FakeResp(400, [b'{"error":{"message":"max tokens \\u003e 131072"}}']))
    seq2 = [FakeResp(400, [b'{"error":{"message":"max tokens \\u003e 131072"}}']),
            FakeResp(400, [b'{"error":{"message":"context 1048576 exceeded"}}'])]
    escaped.session.post = lambda *a, **kw: seq2.pop(0)
    r = cp.measure_context(escaped, "MiniMax-M3")
    check("JSON 转义的上限也能重试", r["ok"] and r["context"] == 1048576, r)

    class FakeWeb:
        kind = "web"
        cid = "web"
    r = cp.measure_context(FakeWeb(), "deepseek-chat")
    check("web 跳过", not r["ok"] and "跳过" in r["detail"], r)


class FakeDirect:
    kind = "zhanlu"
    cid = "zhanlu"

    def __init__(self, info):
        self.info = info
        self.asked = []

    def meta_for(self, model):
        self.asked.append(model)
        return self.info


def test_zhanlu_direct():
    print("== Zhanlu 直连 ==")
    r = cp.measure_context(FakeDirect({"context": 1048576, "output": 65536}), "glm-5.3")
    check("直连元数据拿到窗口", r["ok"] and r["context"] == 1048576, r)
    check("直连标 provider-meta", r["method"] == "provider-meta", r)
    check("detail 写 /gateway/v1/model/info", "/gateway/v1/model/info" in r["detail"], r)
    r = cp.measure_context(FakeDirect({"context": 262144, "output": 65536}), "qwen3.6-35b-a3b")
    check("不同模型各取各的窗口", r["ok"] and r["context"] == 262144, r)
    r = cp.measure_context(FakeDirect(None), "glm-5.3")
    check("无元数据=未测出", not r["ok"] and r["context"] is None
          and "元数据" in r["detail"], r)
    r = cp.measure_context(FakeDirect({"context": 0}), "glm-5.3")
    check("context=0 不算测出", not r["ok"], r)

    class NoMeta:
        kind = "zhanlu"
        cid = "zhanlu"

    r = cp.measure_context(NoMeta(), "glm-5.3")
    check("无 meta_for 不报错", not r["ok"] and "元数据" in r["detail"], r)


def test_config_fields():
    print("== 配置字段 ==")
    raw = {"channels": [{"id": "mw", "kind": "mobilework"}],
           "model_pool": [{"id": "dsv4.1-flash", "providers": ["mw"],
                           "context_length": 389120,
                           "context_probe": {"context": 389120, "source": "preflight",
                                             "method": "preflight", "detail": "上游实测",
                                             "checked_at": 1765000000.0, "cid": "mw"}}]}
    cfg, errors, warnings = validate_config(raw)
    check("配置校验无错", not errors, errors)
    entry = cfg["model_pool"][0]
    check("实测窗口保留", entry.get("context_length") == 389120, entry)
    check("探测记录保留", entry.get("context_probe", {}).get("checked_at") == 1765000000.0, entry)

    bad = json.loads(json.dumps(raw))
    bad["model_pool"][0]["context_length"] = "not-a-number"
    cfg2, errs2, warns2 = validate_config(bad)
    check("坏数据不入库", "context_length" not in cfg2["model_pool"][0], cfg2)
    bad["model_pool"][0]["context_length"] = 99999999999
    cfg3, _, _ = validate_config(bad)
    check("超范围不入库", "context_length" not in cfg3["model_pool"][0], cfg3)


def main():
    test_extract()
    test_mobilework()
    test_official()
    test_zhanlu_direct()
    test_config_fields()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
