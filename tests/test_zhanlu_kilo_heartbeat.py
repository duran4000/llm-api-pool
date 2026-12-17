"""
zhanlu 长任务 SSE 心跳保活回归测试

背景：2026-12-14 实测 Trae 提交 180 条历史的长任务，Kilo 侧一路正常执行 bash
工具到 3m44s，但中转 timeout=600 根本没触发、失败链无记录——是 Trae 客户端
约 90s 读超时先断开报 4028。Kilo 的 message 端点一次性返回 JSON，agent 执行
期间链路静默，读超时计时器一直累加。

修复：仅 zhanlu + stream=True 时把 chat 丢后台 task，等待期间每 15s 发一帧
SSE 注释 `: ping\\n\\n`（不进正文/历史/token 统计），socket 有字节即重置客户端
读超时。其他通道（mobilework/official 等）代码路径完全不变。

覆盖：
  S1 心跳帧是 SSE 注释（以 ':' 开头，非 data:、无正文、无 [DONE]）
  S2 间隔常量 15s（远小于 90s 读超时）
  S3 helper 存在且只由 kind=="zhanlu_kilo" + stream 分支调用
  S4 其他通道原路径仍在（run_in_threadpool(adapter.chat...) 保留）
  I1 真实异步：chat 慢 2s 时等待期发出心跳帧
  I2 心跳帧不含任何正文/usage/[DONE]
  I3 chat 完成后真实 SSE chunk 与 usage 被正确转发、账本记录 ok
  I4 chat 抛 UpstreamError 时流内发 error+[DONE]，记录失败

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_heartbeat.py
"""
import asyncio
import json
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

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


def _static():
    src = open(os.path.join(ROOT, "app", "routes.py"), encoding="utf-8").read()
    check("S1 心跳帧为 SSE 注释非 data",
          'ZHANLU_HEARTBEAT_FRAME = b": ping\\n\\n"' in src)
    check("S2 心跳间隔 15s", "ZHANLU_HEARTBEAT_INTERVAL = 15" in src)
    gate = ('if stream and getattr(adapter, "kind", "") == "zhanlu_kilo":' in src
            and "_zhanlu_stream_with_heartbeat(" in src)
    check("S3 仅 zhanlu_kilo+stream 走心跳 helper", gate)
    check("S4 其他通道原 chat 调用保留",
          "result, out_model, usage = await run_in_threadpool(" in src)
    # 心跳 helper 里失败走流内 error 帧，不改 HTTP 状态
    helper = src[src.index("async def _zhanlu_stream_with_heartbeat"):
                 src.index("# ---------------------------------------------------------------- 健康")]
    check("S5 失败在流内发 error+[DONE]",
          "data: [DONE]" in helper and "yield (\"data: %s\\n\\n\"" in helper)
    # usage 解析移到了 _zhanlu_filter_chunks 辅助函数（去重重构），仍不污染 token。
    check("S6 心跳帧不是 usage 帧（不污染 token）",
          ("u.get(\"prompt_tokens\")" in helper
           or "u.get(\"prompt_tokens\")" in src)
          and "ZHANLU_HEARTBEAT_FRAME" in helper)


class _FakePool:
    def __init__(self):
        self.success = []
        self.failure = []
        self.pinned = []

    def record_success(self, a):
        self.success.append(a.cid)

    def record_failure(self, a, exc):
        self.failure.append(a.cid)
        return False

    def pin_key(self, key, val):
        self.pinned.append((key, val))


class _FakeAdapter:
    kind = "zhanlu_kilo"

    def __init__(self, delay=2.0, chunks=None, fail=None):
        self.cid = "zhanlu-kilo"
        self.delay = delay
        self.chunks = chunks or []
        self.fail = fail
        self.recorded = []

    def record(self, ok, **kw):
        self.recorded.append((ok, kw))

    def chat(self, body, stream, on_session=None, origin=None):
        # 接受但不高调用 on_session：本测试专注心跳/转发，不引入真实进度读取。
        time.sleep(self.delay)
        if self.fail:
            raise self.fail
        return iter(self.chunks), "deepseek-v4.1-flash", {
            "prompt_tokens": 100, "completion_tokens": 20}


def _sse_chunk(content, usage=None):
    obj = {"choices": [{"delta": {"content": content}}]}
    if usage:
        obj["usage"] = usage
    return ("data: %s\n\n" % json.dumps(obj)).encode("utf-8")


def _collect(make_resp):
    """在同一事件循环里创建 helper 并消费其帧（与 FastAPI 行为一致）。"""
    frames = []

    async def _run():
        resp = await make_resp()
        t = time.time()
        async for frame in resp.body_iterator:
            frames.append((time.time() - t, frame))
        return time.time() - t

    elapsed = asyncio.run(_run())
    return frames, elapsed


def _integration():
    import routes as R
    from base import UpstreamError
    _zhanlu_stream_with_heartbeat = R._zhanlu_stream_with_heartbeat
    # 测试加速：把心跳间隔压到 0.5s，2s 的假 chat 能发多帧，不必等真实 15s。
    R.ZHANLU_HEARTBEAT_INTERVAL = 0.5

    def _args(adapter, recent):
        return dict(
            adapter=adapter, attempt_body={"model": "x", "messages": []},
            attempt_model="deepseek-v4.1-flash", cid="zhanlu",
            resolved="deepseek-v4.1-flash@zhanlu", virtual_headers={},
            body={"messages": [{"role": "user", "content": "hi"}]},
            t0=time.time(), pool=_FakePool(), key="k", is_virtual=False,
            log_recent=lambda *a, **kw: recent.append((a, kw)))

    # I1/I2/I3：慢 chat + 真实 chunk
    chunks = [_sse_chunk("你"), _sse_chunk("好"),
              _sse_chunk("", {"prompt_tokens": 100, "completion_tokens": 20})]
    adapter = _FakeAdapter(delay=2.0, chunks=chunks)
    recent = []
    frames, elapsed = _collect(lambda: _zhanlu_stream_with_heartbeat(**_args(adapter, recent)))
    hb = [(t, f) for t, f in frames if f.startswith(b": ping")]
    data = [(t, f) for t, f in frames if f.startswith(b"data:")]
    check("I1 慢 chat 等待期发心跳帧", len(hb) >= 1, "hb=%d" % len(hb))
    check("I1 心跳帧早于真实数据", bool(hb) and bool(data) and hb[0][0] < data[0][0],
          "hb=%.2f data=%.2f" % (hb[0][0] if hb else -1, data[0][0] if data else -1))
    check("I2 心跳帧无正文/usage/DONE",
          all(f == b": ping\n\n" for _, f in hb))
    check("I3 真实数据完整转发", len(data) == len(chunks), "data=%d" % len(data))
    joined = b"".join(f for _, f in data).decode("utf-8", "replace")
    # JSON 里中文是 \uXXXX 转义，逐个解析 data 帧取 content 再拼接
    contents = []
    for line in joined.split("\n"):
        if not line.startswith("data:"):
            continue
        try:
            obj = json.loads(line[5:].strip())
        except Exception:
            continue
        for ch in obj.get("choices") or []:
            contents.append((ch.get("delta") or {}).get("content") or "")
    check("I3 正文正确", "".join(contents) == "你好", repr("".join(contents)))
    check("I3 token 账本记 ok", bool(recent) and recent[-1][1].get("prompt") == 100,
          str(recent[-1][1]) if recent else "no record")
    check("I3 成功 record", bool(adapter.recorded) and adapter.recorded[-1][0] is True,
          str(adapter.recorded))

    # I4：chat 失败 → 流内 error+[DONE]
    adapter2 = _FakeAdapter(delay=0.1, fail=UpstreamError("upstream_unavailable", "boom"))
    recent2 = []
    frames2, _ = _collect(lambda: _zhanlu_stream_with_heartbeat(**_args(adapter2, recent2)))
    joined2 = b"".join(f for _, f in frames2).decode("utf-8", "replace")
    check("I4 失败发 error 帧", '"error"' in joined2 and "boom" in joined2, joined2[:160])
    check("I4 失败以 [DONE] 收尾", "[DONE]" in joined2)
    check("I4 失败记 recent", bool(recent2) and recent2[-1][0][1] is False,
          str(recent2[-1][0]) if recent2 else "no record")


def _keepalive_tests():
    """方案 B：静默期有效 data: 帧，重置 Trae 约 300s 无进展看门狗。"""
    import routes as R
    print("\n=== keepalive (方案B) ===")
    helper = R._zhanlu_stream_with_heartbeat
    old_interval = R.ZHANLU_HEARTBEAT_INTERVAL
    R.ZHANLU_HEARTBEAT_INTERVAL = 0.2

    def _args(adapter, recent):
        return dict(
            adapter=adapter, attempt_body={"model": "x", "messages": []},
            attempt_model="deepseek-v4.1-flash", cid="zhanlu",
            resolved="deepseek-v4.1-flash@zhanlu", virtual_headers={},
            body={"messages": [{"role": "user", "content": "hi"}]},
            t0=time.time(), pool=_FakePool(), key="k", is_virtual=False,
            log_recent=lambda *a, **kw: recent.append((a, kw)))

    try:
        # K1~K5 静默 2s 任务，保活间隔 0.6s
        a = _FakeAdapter(delay=2.0, chunks=[_sse_chunk("好")])
        a.silent_keepalive_sec = 0.6
        frames, _ = _collect(lambda: helper(**_args(a, [])))
        ka = [f for _, f in frames if b"<!--zl-progress-->" in f]
        check("K1 静默期补出有效 data: 帧", len(ka) >= 2 and all(
            f.startswith(b"data:") for f in ka), "count=%d" % len(ka))
        parsed = []
        for f in ka:
            obj = json.loads(f.decode("utf-8")[5:].strip())
            parsed.append(obj)
            check("K2 保活帧无 usage / 非终态",
                  not obj.get("usage") and obj["choices"][0]["finish_reason"] is None)
        texts = [(o["choices"][0]["delta"].get("content") or "") for o in parsed]
        check("K3 保活帧标记成对完整",
              all("<!--zl-progress-->" in t and "<!--/zl-progress-->" in t
                  and "[进度]" in t for t in texts), [t[:60] for t in texts])
        check("K4 : ping 注释帧仍在", any(f == b": ping\n\n" for _, f in frames))
        # 防污染：回传 Kilo 时被剥离、对话指纹被剥离
        sys.path.insert(0, os.path.join(ROOT, "app", "adapters"))
        import zhanlu_kilo
        import zhanlu_kilo_sessions as zs
        joined = "".join(texts)
        check("K5 标记被 _strip_progress 剥离",
              "<!--zl-progress-->" not in zhanlu_kilo.ZhanluKiloAdapter._strip_progress(joined)
              and "静默保活" not in zhanlu_kilo.ZhanluKiloAdapter._strip_progress(joined))
        check("K6 标记不进对话指纹",
              "<!--zl-progress-->" not in zs.fingerprint(
                  [{"role": "user", "content": "hi"},
                   {"role": "assistant", "content": joined + "真回答"}])
              and "真回答" in zs.fingerprint(
                  [{"role": "user", "content": "hi"},
                   {"role": "assistant", "content": joined + "真回答"}]))

        # K7 关闭（0）时不发保活帧，只发 : ping
        b = _FakeAdapter(delay=1.2, chunks=[_sse_chunk("好")])
        b.silent_keepalive_sec = 0
        frames_b, _ = _collect(lambda: helper(**_args(b, [])))
        check("K7 silent_keepalive_sec=0 关闭保活",
              not any(b"<!--zl-progress-->" in f for _, f in frames_b)
              and any(f == b": ping\n\n" for _, f in frames_b))

        # K8 默认 60s 时短任务不误发保活帧（_FakeAdapter 不带该属性）
        c = _FakeAdapter(delay=1.2, chunks=[_sse_chunk("好")])
        frames_c, _ = _collect(lambda: helper(**_args(c, [])))
        check("K8 默认间隔下短静默不误发",
              not any(b"<!--zl-progress-->" in f for _, f in frames_c))

        # K9 保活不设 pushed_reasoning：最终结果的 reasoning 帧不被剔除
        rchunk = ("data: %s\n\n" % json.dumps(
            {"choices": [{"delta": {"reasoning_content": "我的思考"}}]})).encode()
        d = _FakeAdapter(delay=1.6, chunks=[rchunk, _sse_chunk("好")])
        d.silent_keepalive_sec = 0.6
        frames_d, _ = _collect(lambda: helper(**_args(d, [])))
        joined_d = b"".join(f for _, f in frames_d).decode("utf-8", "replace")
        check("K9 最终 reasoning 未被误剔除", "我的思考" in joined_d, joined_d[:200])
    finally:
        R.ZHANLU_HEARTBEAT_INTERVAL = old_interval


def _dual_channel_tests():
    """进度双通道开关 progress_as_content：默认关（思考可折叠、正文不重复）。"""
    import routes as R
    print("\n=== progress_as_content 开关 ===")
    helper = R._zhanlu_stream_with_heartbeat
    old_interval = R.ZHANLU_HEARTBEAT_INTERVAL
    old_progress_cls = R.ZhanluKiloProgress
    R.ZHANLU_HEARTBEAT_INTERVAL = 0.2

    class _FakeProgress:
        def __init__(self, sid):
            self.n = 0

        def poll(self):
            self.n += 1
            return ["第一步思考内容\n第二步执行"] if self.n == 1 else []

    class _SessionAdapter(_FakeAdapter):
        def chat(self, body, stream, on_session=None, origin=None):
            if on_session:
                on_session("ses_fake")
            return super().chat(body, stream, on_session=None)

    def _args(adapter, recent):
        return dict(
            adapter=adapter, attempt_body={"model": "x", "messages": []},
            attempt_model="deepseek-v4.1-flash", cid="zhanlu",
            resolved="deepseek-v4.1-flash@zhanlu", virtual_headers={},
            body={"messages": [{"role": "user", "content": "hi"}]},
            t0=time.time(), pool=_FakePool(), key="k", is_virtual=False,
            log_recent=lambda *a, **kw: recent.append((a, kw)))

    def _run(flag):
        a = _SessionAdapter(delay=0.8, chunks=[_sse_chunk("好")])
        if flag is not None:
            a.progress_as_content = flag
        frames, _ = _collect(lambda: helper(**_args(a, [])))
        joined = b"".join(f for _, f in frames).decode("utf-8", "replace")
        return joined

    try:
        R.ZhanluKiloProgress = _FakeProgress
        off = _run(False)
        check("P1 关闭时 reasoning 进度仍在", "第一步思考内容" in off)
        check("P2 关闭时正文不再重复进度",
              "<!--zl-progress-->" not in off, "仍有进度标记帧")
        on = _run(True)
        check("P3 打开时 reasoning 进度仍在", "第一步思考内容" in on)
        check("P4 打开时正文补一份带标记进度",
              "<!--zl-progress-->" in on and "第二步执行" in on)
        check("P5 打开时正文用硬换行格式",
              "第一步思考内容\\n\\n第二步执行" in on, "未找到 _format_progress 结果")
        fallback = _run(None)
        check("P6 adapter 无该属性时回退默认关闭",
              "<!--zl-progress-->" not in fallback and "第一步思考内容" in fallback)
    finally:
        R.ZHANLU_HEARTBEAT_INTERVAL = old_interval
        R.ZhanluKiloProgress = old_progress_cls


def main():
    print("=== static ===")
    _static()
    print("=== integration ===")
    _integration()
    _keepalive_tests()
    _dual_channel_tests()
    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
