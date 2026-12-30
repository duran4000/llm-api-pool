"""
MobileWork 请求ID回归测试：

官方平台「消耗明细」的请求ID = 网关 x-msg-id。MobileWork 本地代理会透传
入站 x-msg-id，因此中转必须在转发时生成同格式 ID，且 preflight 重试沿用
同一个，避免一次请求在明细里出现两条不同请求ID。

运行：C:/Python314/python.exe tests/test_mobilework_msgid.py
"""
import io
import json
import sys
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

from mobilework import _BASE62 as BASE62, MobileWorkAdapter, new_msg_id  # noqa: E402
import mobilework  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS", name)
    else:
        FAIL += 1
        print("  FAIL", name, detail)


def make_adapter():
    a = MobileWorkAdapter.from_config(
        "mw", {"name": "test", "port_file": "/nonexistent",
               "models": {"auto": {"upstream_path": "mw-auto",
                                   "upstream_model": "auto", "context": 196608},
                          "dsv4.1-flash": {"upstream_path": "moma-dsv4-1-flash",
                                           "upstream_model": "dsv4.1-flash",
                                           "context": 389120}}})
    a._read_proxy_port = lambda: 11911
    return a


class FakeResp:
    status = 200
    headers = {}

    def read(self, *_args):
        return json.dumps({"usage": {"prompt_tokens": 1, "completion_tokens": 2},
                           "choices": []}).encode("utf-8")

    def close(self):
        pass


def lower_headers(req):
    return {k.lower(): v for k, v in req.headers.items()}


def test_format():
    mid = new_msg_id()
    core = mid[4:]
    check("msg_ 前缀", mid.startswith("msg_"), mid)
    check("12hex + 14base62", len(core) == 26, (len(core), core))
    check("时间戳段是 hex", all(c in "0123456789abcdef" for c in core[:12]), core[:12])
    check("随机段是 base62", all(c in BASE62 for c in core[12:]), core[12:])


def test_unique_same_millisecond():
    ids = [new_msg_id() for _ in range(500)]
    check("同毫秒不重复", len(set(ids)) == len(ids), len(set(ids)))


def test_forward_sends_header():
    a = make_adapter()
    seen = []

    def fake_urlopen(req, timeout=None):
        seen.append(lower_headers(req))
        return FakeResp()

    orig = mobilework.urllib.request.urlopen
    mobilework.urllib.request.urlopen = fake_urlopen
    try:
        _data, _model, usage = a.chat(
            {"model": "dsv4.1-flash", "messages": [{"role": "user", "content": "hi"}],
             "max_tokens": 16}, stream=False)
    finally:
        mobilework.urllib.request.urlopen = orig

    check("转发带 x-msg-id", len(seen) == 1 and bool(seen[0].get("x-msg-id")), seen)
    check("usage 回传同一 ID", usage.get("_msg_id") == seen[0].get("x-msg-id"),
          (usage, seen))
    check("仍是标准授权头", seen[0].get("authorization") == "Bearer proxy", seen)


def test_preflight_retry_reuses_same_id():
    a = make_adapter()
    seen = []
    detail = (b"estimated 170000 prompt tokens exceeds the model's maximum safe "
              b"input of 160000 tokens (context 196608, max_tokens 20000)")

    def fake_urlopen(req, timeout=None):
        seen.append(lower_headers(req))
        if len(seen) == 1:
            raise urllib.error.HTTPError(req.full_url, 400, "bad", {}, io.BytesIO(detail))
        return FakeResp()

    orig = mobilework.urllib.request.urlopen
    mobilework.urllib.request.urlopen = fake_urlopen
    try:
        _data, _model, usage = a.chat(
            {"model": "dsv4.1-flash", "messages": [{"role": "user", "content": "hi"}],
             "max_tokens": 20000}, stream=False)
    finally:
        mobilework.urllib.request.urlopen = orig

    check("确实重试了两次", len(seen) == 2, len(seen))
    check("重试共用同一 ID", len(seen) == 2
          and seen[0].get("x-msg-id") == seen[1].get("x-msg-id"), seen)
    check("usage 与请求头同一 ID", usage.get("_msg_id") == seen[0].get("x-msg-id"),
          (usage, seen))


def test_stream_returns_id():
    a = make_adapter()

    class StreamResp(FakeResp):
        def read(self, _n):
            return b""

    def fake_urlopen(req, timeout=None):
        return StreamResp()

    orig = mobilework.urllib.request.urlopen
    mobilework.urllib.request.urlopen = fake_urlopen
    try:
        _gen, _model, usage = a.chat(
            {"model": "auto", "messages": [{"role": "user", "content": "hi"}]},
            stream=True)
    finally:
        mobilework.urllib.request.urlopen = orig

    check("流式 usage 带 ID", str(usage.get("_msg_id", "")).startswith("msg_"), usage)


def test_defaults_match_upstream():
    """2026-12-30：官方只剩 auto，coding / dsv4.1-flash 已下线，不得继续写死。"""
    a = MobileWorkAdapter.from_config(
        "mw", {"name": "test", "port_file": "/nonexistent"})
    check("默认只列出 auto", [m["id"] for m in a.list_models()] == ["auto"],
          [m["id"] for m in a.list_models()])
    a._read_proxy_port = lambda: 11911
    check("空模型名回退 auto", a._resolve("")[1] == "auto", a._resolve(""))
    import adapters.mobilework as amw, model_probe
    check("管理页探测复用同一份表",
          model_probe._MW_DEFAULTS is amw.DEFAULT_MODELS)
    check("模型检测只列出 auto",
          [m["id"] for m in model_probe._from_model_table({})] == ["auto"],
          [m["id"] for m in model_probe._from_model_table({})])


if __name__ == "__main__":
    test_format()
    test_unique_same_millisecond()
    test_forward_sends_header()
    test_preflight_retry_reuses_same_id()
    test_stream_returns_id()
    test_defaults_match_upstream()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
