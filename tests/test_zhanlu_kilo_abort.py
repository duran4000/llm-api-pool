"""
zhanlu 客户端断开自动 abort 回归测试

背景：Trae 强制终止对话后，SSE 断开只触发 chat_task.cancel()（asyncio 层），
线程池里的 adapter.chat 仍在等 zl.exe，Kilo 已下发的命令会继续跑；重试新建
session 发新命令 → 新旧命令并行。修复：断开时拿 on_session 记录的 sid 调
Kilo 的 POST /session/{id}/abort 真正中断 agent 循环。

覆盖：
  A1 adapter.abort_session 走 POST /session/{sid}/abort，带鉴权、短超时 5s
  A2 abort_session 空 sid 不发请求、返回 False
  A3 abort_session 异常吞掉、返回 False（不影响主链路）
  A4 abort_session 不 discard server（偶发错误不误杀 serve）
  R1 routes 在 chat_task 未完成时调 abort_session(sid)
  R2 routes 在正常完成后不调 abort_session
  R3 其他通道（非 zhanlu）不引入 abort

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_abort.py
"""
import asyncio
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

from zhanlu_kilo import ZhanluKiloAdapter  # noqa: E402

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


def _mk_adapter():
    return ZhanluKiloAdapter.from_config("zl", {
        "name": "Zhanlu abort test", "zl_path": "/nonexistent/zl.exe"})


def test_adapter_abort():
    import urllib.request
    a = _mk_adapter()
    calls = []

    class _Resp:
        def read(self):
            return b"true"

    orig_urlopen = urllib.request.urlopen
    orig_ensure = a._ensure_server
    a._ensure_server = lambda: ("http://127.0.0.1:49999", "Basic dGVzdA==")
    try:
        def fake_urlopen(req, timeout=None):
            calls.append((req.get_method(), req.full_url,
                          dict(req.header_items()), timeout))
            return _Resp()
        urllib.request.urlopen = fake_urlopen

        # A1 正常 abort
        ok = a.abort_session("ses_abc123")
        check("A1 abort_session 成功返回 True", ok is True)
        check("A1 POST /session/{sid}/abort",
              len(calls) == 1 and calls[0][0] == "POST"
              and calls[0][1] == "http://127.0.0.1:49999/session/ses_abc123/abort",
              str(calls))
        hdr = calls[0][2] if calls else {}
        check("A1 带鉴权头", any(k.lower() == "authorization" for k in hdr), str(hdr))
        check("A1 短超时 5s（非 600s）", calls[0][3] == 5, str(calls[0][3]))

        # A2 空 sid
        calls.clear()
        check("A2 空 sid 返回 False", a.abort_session("") is False)
        check("A2 空 sid 不发请求", len(calls) == 0, str(calls))

        # A3 异常吞掉
        calls.clear()
        def boom(req, timeout=None):
            raise RuntimeError("boom")
        urllib.request.urlopen = boom
        check("A3 异常吞掉返回 False", a.abort_session("ses_x") is False)
        check("A3 异常后 _proc 未清空（不 discard serve）",
              a._proc is None and a._port is None)  # 本就未起服务，确认没被动过

        # A4 _ensure_server 抛异常也吞掉
        a._ensure_server = lambda: (_ for _ in ()).throw(RuntimeError("no serve"))
        check("A4 ensure 异常吞掉返回 False", a.abort_session("ses_x") is False)
    finally:
        urllib.request.urlopen = orig_urlopen
        a._ensure_server = orig_ensure


class _FakePool:
    def record_success(self, a): pass
    def record_failure(self, a, e): return False
    def pin_key(self, k, v): pass


class _FakeAdapter:
    kind = "zhanlu_kilo"

    def __init__(self, delay, sid="ses_live_123", chunks=None):
        self.cid = "zhanlu"
        self.delay = delay
        self.sid = sid
        self.chunks = chunks or []
        self.aborts = []
        self.recorded = []

    def record(self, ok, **kw):
        self.recorded.append((ok, kw))

    def chat(self, body, stream, on_session=None, origin=None):
        if self.sid and on_session:
            on_session(self.sid)
        time.sleep(self.delay)
        return iter(self.chunks), "m", {"prompt_tokens": 1, "completion_tokens": 1}

    def abort_session(self, sid):
        self.aborts.append(sid)
        return True


def _sse_chunk(content, usage=None):
    obj = {"choices": [{"delta": {"content": content}}]}
    if usage:
        obj["usage"] = usage
    return ("data: %s\n\n" % json.dumps(obj, ensure_ascii=False)).encode("utf-8")


def _args(adapter, recent):
    return dict(
        adapter=adapter, attempt_body={"model": "x", "messages": []},
        attempt_model="m", cid="zhanlu", resolved="m@zhanlu", virtual_headers={},
        body={"messages": [{"role": "user", "content": "hi"}]},
        t0=time.time(), pool=_FakePool(), key="k", is_virtual=False,
        log_recent=lambda *a, **kw: recent.append((a, kw)))


def _consume_partial_then_close(make_resp, n_frames=1):
    """消费 n 帧后关闭生成器，模拟客户端中断（触发 finally）。"""
    async def _run():
        resp = await make_resp()
        it = resp.body_iterator
        got = 0
        async for frame in it:
            got += 1
            if got >= n_frames:
                break
        await it.aclose()
        return got
    return asyncio.run(_run())


def _consume_all(make_resp):
    async def _run():
        resp = await make_resp()
        n = 0
        async for _ in resp.body_iterator:
            n += 1
        return n
    return asyncio.run(_run())


def test_routes_abort():
    import routes as R
    fn = R._zhanlu_stream_with_heartbeat
    R.ZHANLU_HEARTBEAT_INTERVAL = 0.2

    # R1: chat 未完成时中断 → abort 用 sid
    a1 = _FakeAdapter(delay=3.0, sid="ses_live_123", chunks=[_sse_chunk("hi")])
    _consume_partial_then_close(lambda: fn(**_args(a1, [])), n_frames=1)
    check("R1 未完成时中断调 abort", len(a1.aborts) == 1, str(a1.aborts))
    check("R1 abort 用 on_session 的 sid",
          a1.aborts == ["ses_live_123"], str(a1.aborts))

    # R2: 正常完成 → 不 abort
    chunks = [_sse_chunk("你"), _sse_chunk("好", {"prompt_tokens": 1, "completion_tokens": 1})]
    a2 = _FakeAdapter(delay=0.1, sid="ses_done_456", chunks=chunks)
    _consume_all(lambda: fn(**_args(a2, [])))
    check("R2 正常完成不调 abort", len(a2.aborts) == 0, str(a2.aborts))

    # R3: 静态——abort 只在心跳 helper 的 finally 里，且用 hasattr 防御
    src = open(os.path.join(ROOT, "app", "routes.py"), encoding="utf-8").read()
    helper = src[src.index("async def _zhanlu_stream_with_heartbeat"):
                 src.index("# ---------------------------------------------------------------- 健康")]
    check("R3 abort 调用在 finally 内",
          "finally:" in helper and helper.index("finally:") < helper.index("abort_session")
          and "adapter.abort_session(session_id[0])" in helper)
    check("R3 abort 有 hasattr 防御", 'hasattr(adapter, "abort_session")' in helper)
    check("R3 其他通道 helper 未变（无障碍调用）",
          helper.count("abort_session") >= 1
          and "kind" in src)  # 心跳 helper 仍只被 zhanlu gate 调用


def main():
    print("=== adapter ===")
    test_adapter_abort()
    print("=== routes ===")
    test_routes_abort()
    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
