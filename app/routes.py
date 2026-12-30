"""
OpenAI 兼容路由 + 状态端点
=========================
/v1/chat/completions   （支持 auto 多通道降级与指定通道）
/v1/models             （聚合池内各通道模型，去重）
/v1/status             （池子与通道状态，需鉴权）
/healthz               （免鉴权健康检查）
"""
import asyncio
import json
import logging
import time
import uuid
from pathlib import Path

from fastapi import APIRouter, Request, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool, iterate_in_threadpool

from auto_router import request_modalities, has_data_uri_image
from base import UpstreamError, UPSTREAM_UNAVAILABLE
from client_origin import RESOLVER as DEFAULT_ORIGIN_RESOLVER
from common import estimate_tokens, MODEL_CID_SEP, parse_model_ref
from config_paths import logs_dir
from model_health import is_quota_exhausted
import rc_trace
import chain_fail_trace
from zhanlu_kilo_progress import ZhanluKiloProgress
import anthropic_compat as ac

router = APIRouter()
log = logging.getLogger("pool.routes")

# zhanlu_kilo 长任务 SSE 保活：Kilo 的 message 端点一次性返回完整 JSON，agent
# 执行数分钟期间链路上一个字节都没有，Trae 客户端读超时约 90s 会先断开（4028）。
# 只对 zhanlu_kilo + stream=True 启用：task 未完成时定时发 SSE 注释帧（非 data:、非正文，
# 不会污染对话历史与 token 统计），socket 有字节即可重置客户端读超时。
ZHANLU_HEARTBEAT_INTERVAL = 15          # 秒；15s 一帧，远小于 90s 读超时
ZHANLU_HEARTBEAT_FRAME = b": ping\n\n"  # SSE 注释帧，OpenAI 客户端忽略但不计时超时

# 非 zhanlu_kilo 流式请求：先同步等待候选结果最多这么多秒再决定响应形态。
# 宽限内完成 -> 保持既有状态码语义（4xx 400 / 全失败 502）；超过宽限 -> 先返回
# SSE 响应（200），流内每 ZHANLU_HEARTBEAT_INTERVAL 秒发 : ping 保活，期间后台
# 继续做同通道重试与轮换回退，命中可用模型后无缝续流（避免 Trae ~90s 读超时 4028）。
# 20s 远小于 Trae 约 90s 客户端读超时，又足以覆盖大多数上游快速失败/短响应。
STREAM_ACQUIRE_GRACE = 20.0

# 静默期「有效 data: 帧」保活（方案 B）。2026-12-15 实测：Trae 云端对长时间无
# 有效 SSE 事件的 round 有 ~300s 看门狗，到点会原样重放整条请求（两次重放分别
# 在首个有效帧后 300.7s / 301.2s），于是新旧后台任务并行。: ping 是注释帧，
# 只重置 socket 读超时，不被当成有效事件。静默超过该秒数后补一帧带进度标记的
# 有效 data: 帧，持续重置看门狗；默认值与 ZhanluKiloAdapter.DEFAULT_SILENT_KEEPALIVE_SEC
# 一致，可用通道配置 silent_keepalive_sec 覆盖（0 关闭）。
ZHANLU_SILENT_KEEPALIVE_DEFAULT = 60.0

LLM_POOL_CHUNK_ID = "chatcmpl-"  # 统一前缀（实际 id 由各通道/网关生成）
REASONING_DIAG_PATH = logs_dir() / "reasoning_diag.jsonl"
RC_TRACE_PATH = rc_trace.RC_TRACE_PATH
CHAIN_FAIL_PATH = chain_fail_trace.CHAIN_FAIL_PATH


def _output_tps(completion_tokens, seconds):
    """输出 token/s：流式用首个输出增量到末个输出增量的耗时，非流式用整次请求。

    太短的窗口（<0.05s）不算速度，避免首块即结束的极小请求冲出天文数字。
    token 口径沿用 usage 的 completion_tokens；没有 usage 时用本地估算值。
    """
    try:
        tokens = max(0, int(completion_tokens or 0))
        sec = float(seconds or 0.0)
        if tokens <= 0 or sec < 0.01:
            return 0.0
        return round(tokens / sec, 1)
    except (TypeError, ValueError):
        return 0.0


def _diag_reasoning_content(body, error, resolved=""):
    """reasoning_content 400 时记录消息结构（不记正文/token），供定位哪条历史消息漏字段。

    只对报错请求触发，正常请求零开销。落 logs/reasoning_diag.jsonl 追加写：
    每条消息记 role、reasoning_content 是否存在及长度、tool_calls 数、content 长度，
    绝不写消息正文，避免密钥/隐私泄露。
    """
    if "reasoning_content" not in str(error or "").lower():
        return
    try:
        messages = (body or {}).get("messages") or []
        rows = []
        for i, m in enumerate(messages):
            if not isinstance(m, dict):
                rows.append({"i": i, "role": "?", "rc": None})
                continue
            rc = m.get("reasoning_content")
            content = m.get("content")
            # rc: None=字段缺失, 0=空串, >0=字符数；非字符串按 -1 记
            rc_mark = (None if rc is None else
                       (len(rc) if isinstance(rc, str) else -1))
            rows.append({
                "i": i,
                "role": str(m.get("role") or ""),
                "rc": rc_mark,
                "tool_calls": len(m.get("tool_calls") or []) if isinstance(m.get("tool_calls"), list) else 0,
                "content_len": (len(content) if isinstance(content, (str, list)) else 0),
            })
        missing = [r["i"] for r in rows
                   if r["role"] == "assistant" and r["rc"] is None]
        # 时序对照：报错请求里，哪些 assistant 的历史指纹命中「我们发出时有 rc、
        # 客户端发回来时没了」。命中即为客户端存历史时丢字段的铁证。
        lost = rc_trace.analyze(RC_TRACE_PATH, rc_trace.request_view(messages))
        rec = {
            "ts": time.time(), "time": time.strftime("%H:%M:%S"),
            "error": str(error)[:200], "resolved": str(resolved or "")[:120],
            "n_messages": len(rows),
            "assistant_missing_rc": missing,
            "lost_rc_between_client": lost,
            "messages": rows,
        }
        REASONING_DIAG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with REASONING_DIAG_PATH.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:  # noqa: BLE001 诊断绝不能影响主链路
        pass


def _is_retryable_error(exc):
    """上游不可用错误（超时/5xx/连接失败）可在同通道再重试；4xx/401/403/429 不重试。"""
    if getattr(exc, "kind", "") != UPSTREAM_UNAVAILABLE:
        return False
    # 鉴权失败（401/403）与限流/额度（429）在同通道重试没有意义，直接换候选。
    status = getattr(exc, "status", None)
    if isinstance(status, int) and status in (401, 403, 429):
        return False
    return True


class _CandidatePlanner:
    """候选尝试编排：初始链 → 同候选重试 → 轮换其它模型回退。

    - 初始链按 build_chain 结果（显式 @通道/资源池/虚拟 auto）逐个产生候选；
    - 同一候选失败且属上游不可用，可在同通道重试 retry_limit 次（池配置
      same_channel_retries，默认 1）；
    - 初始链耗尽后，若不是虚拟 auto（其链已含全部候选），按 auto_router 的
      轮换/动态排序规则从资源池取其它模型候选（排除已尝试过的 模型@供应商），
      保证「还有可用模型时对话自动续上」；
    - 显式 @通道 的强制语义只作用于链首初始候选；回退候选仍遵守熔断/可用性。
    """
    def __init__(self, pool, chain, chain_models, base_model, is_virtual=False,
                 client_ip="", body=None, allow_fallback=True, router=None):
        self.pool = pool
        self.router = router
        self.queue = []
        for idx, adapter in enumerate(chain or []):
            model = chain_models[idx] if idx < len(chain_models or []) else base_model
            self.queue.append({"model": model, "adapter": adapter,
                               "fallback": False})
        self._seen = {(str(c["model"]), str(c["adapter"].cid))
                      for c in self.queue}
        self._idx = 0
        self._fallback_loaded = False
        self._allow_fallback = bool(allow_fallback) and not is_virtual
        self._client_ip = client_ip or ""
        self._body = body
        try:
            self.retry_limit = max(0, int(getattr(pool, "same_channel_retries", 1)))
        except (TypeError, ValueError):
            self.retry_limit = 1

    def _load_fallback(self):
        self._fallback_loaded = True
        if not self._allow_fallback:
            return
        fn = getattr(self.pool, "fallback_candidates", None)
        if not callable(fn):
            return
        try:
            extra = fn(list(self._seen), client_ip=self._client_ip,
                       body=self._body, router=self.router) or []
        except Exception:  # noqa: BLE001 回退候选异常不能影响主链路
            extra = []
        for model, adapter in extra:
            pair = (str(model), str(getattr(adapter, "cid", "")))
            if pair in self._seen:
                continue
            self._seen.add(pair)
            self.queue.append({"model": str(model), "adapter": adapter,
                               "fallback": True})

    def next_candidate(self):
        if self._idx >= len(self.queue):
            if self._fallback_loaded:
                return None
            self._load_fallback()
        if self._idx >= len(self.queue):
            return None
        cand = self.queue[self._idx]
        self._idx += 1
        return cand

    def __iter__(self):
        """按尝试顺序逐个产出候选（初始链 → 懒加载的轮换回退候选）。"""
        while True:
            cand = self.next_candidate()
            if cand is None:
                return
            yield cand


def _candidate_body(call_body, attempt_model, is_fallback, is_virtual):
    """构造某候选的实际请求体：虚拟/回退候选要换成真实模型名并去掉强制通道。"""
    if not is_virtual and not is_fallback:
        return call_body
    body = dict(call_body)
    body["model"] = attempt_model
    if is_fallback:
        body.pop("pool_channel", None)
    return body


def _handle_attempt_failure(pool, adapter, exc, cid, attempt_model, resolved,
                            attempted, transient_failed, latency, retries_left):
    """一次候选尝试失败后的统一处置（非流式/流式编排共用口径）。

    返回 (action, uexc, should_switch)：
      retry   上游不可用（超时/5xx/连接失败）且仍有同通道重试额度；不计熔断
      reject  请求本身问题（4xx），立即回给客户端，不重试不切换
      next    候选最终失败：计熔断/瞬态标记后切下一候选（含轮换回退）
    """
    if not isinstance(exc, UpstreamError):
        exc = UpstreamError(UPSTREAM_UNAVAILABLE, "%r" % exc)
    adapter.record(False, error=exc.message, latency=latency)
    no_breaker = bool(getattr(exc, "no_breaker", False))
    if _is_retryable_error(exc) and not no_breaker and retries_left > 0:
        # 同通道再试一次：暂不计熔断/不切候选，仅留 trace 便于事后统计重试效果。
        _diag_chain_fail(cid, attempt_model, exc.kind, exc.message,
                         latency, True, attempted, resolved, phase="attempt_retry")
        return "retry", exc, True
    should_switch = pool.record_failure(adapter, exc)
    # 瞬态超时：记下通道，后续同通道的模型候选直接跳过，避免串行干等。
    if getattr(exc, "no_breaker", False):
        transient_failed.add(cid)
    _diag_chain_fail(cid, attempt_model, exc.kind, exc.message,
                     latency, should_switch, attempted, resolved)
    if not should_switch:
        return "reject", exc, False
    return "next", exc, True


def _with_resolved(base_headers, resolved):
    """应答头补 X-Bridge-Resolved-Model：虚拟模型 / 轮换回退落到真实模型时写明落点。"""
    headers = dict(base_headers or {})
    if resolved:
        headers["X-Bridge-Resolved-Model"] = resolved
    return headers


async def _attempt_candidates(pool, planner, call_body, body, is_virtual, forced,
                              key, log_recent, origin, stream):
    """按候选编排尝试：初始链 → 同通道重试 → 轮换回退（资源池其它模型）。

    返回结果描述字典：
      {"kind": "ok", adapter/cid/attempt_model/resolved/result/usage/t0/latency}
      {"kind": "kilo_stream", ...}     流式命中 zhanlu_kilo，交心跳 helper 处理
      {"kind": "error", status, content, headers, error, etype, resolved}
    失败时日志（_log_recent / _diag_*）已在此处落盘，调用方只负责构造响应。
    """
    attempted = []
    transient_failed = set()
    last_err = None
    last_resolved = ""

    def _fail_outcome(status, etype, message, *, cid=None, resolved=""):
        content = {"error": {"message": message, "type": etype,
                             "attempted": attempted}}
        if resolved:
            content["error"]["resolved"] = resolved
        return {"kind": "error", "status": status, "content": content,
                "headers": {"X-Bridge-Source": cid or "none"},
                "error": message, "etype": etype, "resolved": resolved}

    for cand in planner:
        adapter = cand["adapter"]
        cid = adapter.cid
        attempt_model = cand["model"]
        is_fallback = bool(cand.get("fallback"))
        attempt_body = _candidate_body(call_body, attempt_model, is_fallback,
                                       is_virtual)
        resolved = ("%s%s%s" % (attempt_model, MODEL_CID_SEP, cid)
                    if (is_virtual or is_fallback) else "")
        if resolved:
            last_resolved = resolved
        # 瞬态超时（上游卡死）后同一通道的其余模型候选不再逐个等 timeout：
        # zl.exe serve 卡死是通道级故障，换 modelID 只是再干等一个 90s（诊断已
        # 证实 glm-5.3 / v4.1-flash / glm-5.3-flash 接连卡满，合计 270s， Trae
        # 客户端早超时断开）。跳过但记一条 trace，便于观察。
        if cid in transient_failed:
            attempted.append(cid)
            _diag_chain_fail(cid, attempt_model, "transient_skip",
                             "通道 %s 上一模型刚超时，跳过同通道其余候选" % cid,
                             0.0, True, attempted, resolved)
            continue
        # 人工指定通道（pool_channel）绕过熔断判断：运维显式选择，可用于探测恢复
        # 回退候选（轮换出的其它模型）不是人工指定，仍遵守熔断/半开探针。
        if (not forced or is_fallback) and not pool.breaker_allow(cid):
            attempted.append(cid)
            last_err = "通道 %s 熔断中" % cid
            _diag_chain_fail(cid, attempt_model, "breaker_open", last_err,
                             0.0, True, attempted, resolved)
            continue
        attempted.append(cid)
        retries_left = planner.retry_limit
        while True:
            t0 = time.time()
            # zhanlu(Kilo) 长任务保活：只此通道 + 流式请求启用。Kilo 一次性返回完整
            # JSON，agent 执行期间链路静默会让 Trae 约 90s 读超时先断开（4028）。
            # 心跳帧为 SSE 注释，不污染正文/token 统计；其他通道走下面的原路径。
            if stream and getattr(adapter, "kind", "") == "zhanlu_kilo":
                return {"kind": "kilo_stream", "adapter": adapter,
                        "attempt_body": attempt_body,
                        "attempt_model": attempt_model, "cid": cid,
                        "resolved": resolved, "t0": t0, "pool": pool,
                        "key": key, "is_virtual": is_virtual,
                        "log_recent": log_recent, "origin": origin}
            try:
                # 适配器全是同步 requests 调用：放进线程池，避免多个 agent 并发时
                # 阻塞事件循环（否则 /admin、/healthz 会被一个慢上游卡住）。
                chat_kwargs = {"stream": stream}
                if getattr(adapter, "kind", "") == "zhanlu_kilo":
                    chat_kwargs["origin"] = origin
                result, out_model, usage = await run_in_threadpool(
                    adapter.chat, attempt_body, **chat_kwargs)
            except asyncio.CancelledError:
                # 客户端提前断开/任务取消：请求没结算，归还半开探针名额，
                # 否则 HALF_OPEN 通道会被这次取消永久占死，再也无法探活恢复。
                if hasattr(pool, "release_probe"):
                    pool.release_probe(cid)
                raise
            except Exception as exc:  # noqa: BLE001 上游/适配器异常统一分类处置
                latency = time.time() - t0
                action, uexc, _ = _handle_attempt_failure(
                    pool, adapter, exc, cid, attempt_model, resolved,
                    attempted, transient_failed, latency, retries_left)
                last_err = uexc.message
                if action == "retry":
                    # 上游不可用（超时/5xx/连接失败）：同通道再试一次，不计熔断
                    retries_left -= 1
                    continue
                if action == "reject":
                    # 请求本身问题（4xx）：切通道无意义，直接回
                    _diag_reasoning_content(body, uexc.message, resolved)
                    log_recent(cid, False, error=uexc.message,
                               latency=latency, resolved=resolved)
                    return _fail_outcome(400, uexc.kind, uexc.message,
                                         cid=cid, resolved=resolved)
                break  # 候选最终失败：计熔断/瞬态后切下一候选
            # 成功：熔断复位 + 会话亲和钉住。虚拟 auto 模型钉「本轮真实模型 +
            # 供应商」，否则动态排序在同会话里仍能换成同一供应商的另一个模型。
            pool.record_success(adapter)
            pool.pin_key(key, (attempt_model, cid) if is_virtual else cid)
            return {"kind": "ok", "adapter": adapter, "cid": cid,
                    "attempt_model": attempt_model, "resolved": resolved,
                    "result": result, "out_model": out_model,
                    "usage": usage or {}, "t0": t0,
                    "latency": max(0.0, time.time() - t0)}

    # 所有通道都失败
    _diag_reasoning_content(body, last_err, last_resolved)
    log_recent("none", False, error=last_err, latency=0.0,
               resolved=last_resolved)
    return _fail_outcome(502, "all_upstreams_failed",
                         "所有可用通道均失败：%s" % last_err,
                         resolved=last_resolved)


async def _relay_stream_chunks(outcome, body, log_recent):
    """流式转发选中上游的 SSE 帧，同时抓 usage 并记录统计（非 Kilo 流式共用）。"""
    adapter = outcome["adapter"]
    cid = outcome["cid"]
    resolved = outcome["resolved"]
    t0 = outcome["t0"]
    usage = outcome.get("usage") or {}
    result = outcome["result"]
    # 流式响应要边转发边从上游 SSE 里抓 usage：OpenAI 兼容流会在
    # 结束帧带 usage，web 适配器也会自己发一帧。之前流式分支没记
    # token，管理页最近请求与总览统计全是 0（非流式正常）。
    usage_seen = {
        "prompt_tokens": usage.get("prompt_tokens") or 0,
        "completion_tokens": usage.get("completion_tokens") or 0,
    }
    completion_parts = []
    reasoning_parts = []  # 时序诊断：累计流里的 reasoning_content 增量
    # 输出速度窗口：首个有效输出增量 → 末个有效输出增量。
    t_first_out = [None]
    t_last_out = [None]
    buf = b""
    recorded = [False]
    try:
        async for chunk in iterate_in_threadpool(result):
            # chunk 可能是 bytes（official/mobilework 透传）或 str（web），
            # 解析用字节副本，转发仍用原始 chunk 不改变输出类型。
            buf += chunk if isinstance(chunk, bytes) else chunk.encode("utf-8")
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                text = line.strip()
                if not text.startswith(b"data:"):
                    continue
                payload = text[5:].strip()
                if not payload or payload == b"[DONE]":
                    continue
                try:
                    obj = json.loads(payload)
                except Exception:
                    continue
                u = obj.get("usage") or {}
                if u.get("prompt_tokens") is not None:
                    usage_seen["prompt_tokens"] = u["prompt_tokens"]
                if u.get("completion_tokens") is not None:
                    usage_seen["completion_tokens"] = u["completion_tokens"]
                # 没有 usage 帧时用于本地估算，不影响转发内容
                has_delta = False
                for choice in obj.get("choices") or []:
                    delta = choice.get("delta") or {}
                    if delta.get("content"):
                        completion_parts.append(delta["content"])
                        has_delta = True
                    # 只累计文本型 rc 增量；content 片段用于指纹配对。
                    # 不记正文到磁盘，仅内存累计后算 hash。
                    if isinstance(delta.get("reasoning_content"), str):
                        if delta["reasoning_content"]:
                            has_delta = True
                        reasoning_parts.append(delta["reasoning_content"])
                if has_delta:
                    now_out = time.time()
                    if t_first_out[0] is None:
                        t_first_out[0] = now_out
                    t_last_out[0] = now_out
            yield chunk
    except Exception as exc:  # noqa: BLE001 上游流中途断开：按失败记账并在流内报错
        # 已开始转发后无法再换通道（见 DEVNOTES 3.14 已知取舍），但必须给客户端
        # 一个明确的 error 帧 + [DONE]，而不是让 ASGI 直接掐断；同时不能把这次
        # 请求误记为成功（旧实现 finally 会无条件 record(True)）。
        elapsed = max(0.0, time.time() - t0)
        msg = "上游流中断：%r" % exc
        try:
            adapter.record(False, error=msg, latency=elapsed)
        except Exception:  # noqa: BLE001
            pass
        try:
            log_recent(cid, False, error=msg, latency=elapsed, resolved=resolved)
        except Exception:  # noqa: BLE001
            pass
        recorded[0] = True
        err = {"error": {"message": msg, "type": "upstream_unavailable"}}
        if resolved:
            err["error"]["resolved"] = resolved
        yield ("data: %s\n\n" % json.dumps(err, ensure_ascii=False)).encode("utf-8")
        yield b"data: [DONE]\n\n"
    finally:
        if not recorded[0]:
            estimated = False
            if (not usage_seen["prompt_tokens"]
                    and not usage_seen["completion_tokens"]):
                # 有些上游/代理即使收到 include_usage 也不发统计帧；
                # 用请求messages+工具与回复增量做兜底估算，管理页标「≈」。
                try:
                    prompt_src = [body.get("messages") or []]
                    if body.get("tools"):
                        prompt_src.append(body["tools"])
                    usage_seen["prompt_tokens"] = estimate_tokens(
                        json.dumps(prompt_src, ensure_ascii=False))
                    usage_seen["completion_tokens"] = estimate_tokens(
                        "".join(completion_parts))
                    estimated = True
                except Exception:
                    pass
            if t_last_out[0] is not None:
                # 短回复可能全落在一帧里：从请求发出到末个输出增量计时，
                # 才能把上游生成时间算进来；否则只看增量窗口会接近 0。
                gen_sec = max(0.0, t_last_out[0] - t0)
            else:
                gen_sec = max(0.0, time.time() - t0)
            output_tps = _output_tps(usage_seen["completion_tokens"], gen_sec)
            adapter.record(True, latency=gen_sec,
                           prompt_tokens=usage_seen["prompt_tokens"],
                           completion_tokens=usage_seen["completion_tokens"])
            log_recent(cid, True,
                       prompt=usage_seen["prompt_tokens"],
                       completion=usage_seen["completion_tokens"],
                       latency=gen_sec, resolved=resolved,
                       estimated=estimated,
                       msg_id=usage.get("_msg_id") or "",
                       output_tps=output_tps)
            # 时序诊断：本轮送出去的 assistant 指纹 + rc 长度。
            # 用 content 拼回文本（多段）与空 tool_calls 算指纹，
            # 与下一轮客户端发回的历史消息配对。
            try:
                rc_trace.record(RC_TRACE_PATH, {
                    "phase": "out", "ts": time.time(),
                    "time": time.strftime("%H:%M:%S"),
                    "fp": rc_trace.fingerprint("".join(completion_parts)),
                    "rc_len": sum(len(x) for x in reasoning_parts),
                    "resolved": str(resolved or "")[:120],
                })
            except Exception:  # noqa: BLE001
                pass
            recorded[0] = True
        # 关闭上游迭代器（HTTP 响应/生成器），客户端断开或流结束时释放连接。
        closer = getattr(result, "close", None)
        if callable(closer):
            try:
                closer()
            except Exception:  # noqa: BLE001 清理失败不影响统计
                pass


def _diag_chain_fail(cid, attempt_model, kind, error, latency, will_switch,
                     attempted, resolved="", phase="attempt_fail"):
    """候选通道调用失败时落盘原始原因，供降级事后定位。

    此前只有「降级自 X」的标记、没有 X 为什么失败——失败分支只记熔断计数，
    热重载又把计数清零。这里每次失败追加一条，绝不记请求正文。
    """
    try:
        chain_fail_trace.record(
            CHAIN_FAIL_PATH, phase=phase, cid=cid,
            attempt_model=str(attempt_model or "")[:120],
            resolved=str(resolved or "")[:120], kind=str(kind or "")[:80],
            error=str(error or ""), latency=round(latency or 0.0, 2),
            will_switch=bool(will_switch), attempted=list(attempted or []))
    except Exception:  # noqa: BLE001 诊断绝不能影响主链路
        pass

# ---------------------------------------------------------------- 鉴权


def _auth_token(request: Request) -> str:
    """从请求头取客户端 key：OpenAI 走 Authorization: Bearer，
    Anthropic（Claude Code）走 x-api-key 或 Authorization: Bearer。"""
    auth = (request.headers.get("authorization") or "").strip()
    if auth:
        if auth.lower().startswith("bearer "):
            return auth[7:].strip()
        return auth
    return (request.headers.get("x-api-key") or "").strip()


def _check_auth(request: Request):
    from app import API_KEYS, REQUIRE_KEY
    if not API_KEYS or not REQUIRE_KEY:
        return  # 未配置 keys 或显式关闭鉴权
    token = _auth_token(request)
    if token not in API_KEYS:
        raise HTTPException(status_code=401, detail="Invalid API key")


def _cors(r):
    r.headers["Access-Control-Allow-Origin"] = "*"
    return r


# zhanlu 流式响应对外显示的 model 名。Trae 等客户端对「推理模型」才把
# reasoning_content 渲染成可展开思考块，否则压成单行状态提示。伪装成常见
# 推理名试探能否触发多行渲染。设为空串即回退为真实 attempt_model。
# 仅影响 zhanlu 流式帧的显示字段，不改实际调用模型/token/其他通道。
ZHANLU_THINKING_MODEL_NAME = "deepseek-reasoner"

# 进度是否同时走正文通道的历史默认值。Trae 早期把 reasoning_content 压成单行，
# 才需要正文区补一份多行显示；2026-12-15 起 Trae 认了推理模型名、思考可折叠，
# 正文那份变成重复，故默认改为 False。实际以通道配置 progress_as_content 为准
# （由 adapter 承载，管理页保存走热重载即时切换），这里只是 adapter 无该属性时的回退。
ZHANLU_PROGRESS_AS_CONTENT = False
# content 进度的包裹标记：适配器 _messages_to_parts 回传时据此剥离，避免污染 Kilo 上下文。
PROGRESS_MARK_BEGIN = "<!--zl-progress-->"
PROGRESS_MARK_END = "<!--/zl-progress-->"
# 标记帧前后必须带换行：代码块结束符 ``` 与 HTML 注释都要独占一行，Markdown 才会
# 正确闭合围栏、并把 <!--...--> 当注释隐藏。否则 ``` 紧贴标记 → 代码块不闭合 →
# 后续标记/[完成]/下一段 ```text 全被吞进代码块（表现为"代码和文字混在一起"），
# 段末文字紧贴标记还会让相邻两段黏成一行。
PROGRESS_FRAME_PREFIX = "\n" + PROGRESS_MARK_BEGIN + "\n\n"
PROGRESS_FRAME_SUFFIX = "\n\n" + PROGRESS_MARK_END + "\n"


def _zhanlu_display_model(real_model):
    return ZHANLU_THINKING_MODEL_NAME or real_model


def _zhanlu_filter_chunks(result, drop_reasoning, usage_seen, completion_parts,
                          reasoning_parts, display_model=None, stream_id=None):
    """重组 zhanlu 结果 chunk：drop_reasoning 时剔除 reasoning 帧（实时进度已推过），
    保留 content / usage / [DONE] / 注释帧；同时累计 token 与正文/思考用于统计。
    半帧留在 buf 等下一个 chunk，不提前 yield。
    display_model 非空时替换每帧的 model 字段（伪装推理名用）。
    stream_id 非空时替换每帧的 id，使进度帧与结果帧共享同一 id
    （Trae 按 id 分组渲染思考块，id 不同会被当不同消息互相覆盖）。
    """
    buf = b""
    for chunk in result:
        buf += chunk if isinstance(chunk, bytes) else chunk.encode("utf-8")
        out = bytearray()
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            text = line.strip()
            if not text.startswith(b"data:") or text == b"data: [DONE]":
                out += line + b"\n"
                continue
            payload = text[5:].strip()
            if not payload:
                out += line + b"\n"
                continue
            try:
                obj = json.loads(payload)
            except Exception:  # noqa: BLE001
                out += line + b"\n"
                continue
            u = obj.get("usage") or {}
            if u.get("prompt_tokens") is not None:
                usage_seen["prompt_tokens"] = u["prompt_tokens"]
            if u.get("completion_tokens") is not None:
                usage_seen["completion_tokens"] = u["completion_tokens"]
            skip = False
            for choice in obj.get("choices") or []:
                delta = choice.get("delta") or {}
                if delta.get("content"):
                    completion_parts.append(delta["content"])
                if isinstance(delta.get("reasoning_content"), str):
                    reasoning_parts.append(delta["reasoning_content"])
                    if drop_reasoning:
                        skip = True
            if not skip:
                changed = False
                if display_model and obj.get("model") != display_model:
                    obj["model"] = display_model
                    changed = True
                if stream_id and obj.get("id") != stream_id:
                    obj["id"] = stream_id
                    changed = True
                if changed:
                    line = ("data: " + json.dumps(obj, ensure_ascii=False)).encode("utf-8")
                out += line + b"\n"
        if out:
            yield bytes(out)


def _format_progress(text):
    """规范化一段进度文本的换行，供正文通道整段发送（不再按 24 字切片）。

    历史上按 24 字切片是为 Trae 的 reasoning_content 渲染设计的：连续的多个小
    delta 才会被渲染成可展开的多行思考块，单个大 delta 会被压成一行状态提示。
    现在进度正文改走 delta.content，Trae 对正文按 Markdown 把连续 delta 拼接后
    统一渲染，切片不再有收益，只徒增 SSE 帧数，故去掉——整段一帧发完。

    保留的是换行规范化本身（与切片无关的独立需求）：
    - 块外单换行 → \n\n（Markdown 硬换行，保证正文真的断行）；
    - ```text 代码块内保持单换行——块内 \n\n 会被 Markdown 渲染成空行，
      让命令输出看起来支离破碎。
    返回规范化后的整段字符串（不再是 list）。
    """
    import re as _re
    s = str(text or "").replace("\r\n", "\n").replace("\r", "\n")
    # 代码块整体保护：块内原样，块外单换行 → Markdown 硬换行。
    # 围栏长度自适应且成对匹配：ZhanluKiloProgress._tool_text() 的内嵌 block() 会用比内容更长的围栏
    # （应对输出里自带的 ```mermaid 等嵌套块）。行首开围栏 (^`{3,}) 捕获长度，
    # 行首闭围栏 ^\2 用反向引用匹配同长度，避免内层短围栏把块提前闭合、
    # 也避免把 reasoning 里行间的反引号误判成围栏。
    parts = _re.split(r"(^(`{3,})[^\n]*\n.*?^\2[ \t]*$)", s,
                      flags=_re.S | _re.M)
    # split 结果（2 个捕获组）形如 [块外, 整块, 开围栏, 块外, 整块, 开围栏, ...]
    # 每 3 位一组：i%3==0 块外文本、i%3==1 完整代码块、i%3==2 开围栏（丢弃）。
    out = []
    for i, p in enumerate(parts):
        if i % 3 == 0:
            out.append(_re.sub(r"(?<!\n)\n(?!\n)", "\n\n", p))
        elif i % 3 == 1:
            out.append(p)  # 完整代码块，原样保留内部换行
    return "".join(out)


def _is_zhanlu_text_frame(chunk):
    """结果帧是否带非空 content / reasoning_content（打字机只在这类帧后延迟）。

    role 帧的 content 为空、usage / stop / [DONE] 帧无 delta，都不该拖节奏。
    进度帧与静默保活帧由 gen 直接 yield，不经过这里，故标记与 Markdown
    围栏不会被切片或延迟影响。
    """
    try:
        line = chunk.decode("utf-8").strip()
    except Exception:  # noqa: BLE001
        return False
    if not line.startswith("data:") or line == "data: [DONE]":
        return False
    try:
        obj = json.loads(line[5:].strip())
    except Exception:  # noqa: BLE001
        return False
    for choice in obj.get("choices") or []:
        d = choice.get("delta") or {}
        if d.get("content") or d.get("reasoning_content"):
            return True
    return False


async def _zhanlu_stream_with_heartbeat(adapter, attempt_body, attempt_model,
                                        cid, resolved, virtual_headers, body,
                                        t0, pool, key, is_virtual, log_recent,
                                        origin=None):
    """zhanlu(Kilo) 长任务的流式保活转发（仅此通道使用，其他通道走原路径）。

    Kilo 的 /session/{id}/message 一次性返回完整 JSON：agent 执行数分钟期间链路
    上一个字节都没有，Trae 客户端读超时约 90s 会先断开报 4028。这里把 chat 丢到
    后台 task，等待期间每 ZHANLU_HEARTBEAT_INTERVAL 秒发一帧 SSE 注释（`: ping`，
    不是 data: 帧，OpenAI 客户端忽略、不进对话历史、不计 token），socket 有字节
    即可重置客户端读超时。

    实时进度：仅 zhanlu 通道，等待期间轮询会话库(~/.local/share/zhanlu/zhanlu.db)，
    把 agent 的思考(reasoning)与执行(tool)增量转成 delta.reasoning_content 帧推送，
    让 Trae 边跑边看到进度，不再全程静默。只读、按 session 隔离、失败优雅降级。
    若实时进度推送过 reasoning，最终结果里的 reasoning 帧会跳过以免重复。

    静默保活（方案 B）：以上进度帧都是「有效 data: 事件」，会重置 Trae 云端约
    300s 的无进展看门狗；但 zhanlu 的 tool part 在 Start-Sleep 之类的长静默期间
    不更新，poll 无内容，整条流只剩 : ping 注释帧，看门狗不认，到点会原样重放
    整条请求（实测 2026-12-15 11:27:34 / 11:32:50 两次）。因此静默超过
    silent_keepalive_sec（默认 60s，0 关闭）时补一帧带 <!--zl-progress--> 标记的
    有效 data: 帧，文本被 fingerprint()/_strip_progress() 剥离，不污染上下文与指纹。

    局限：流式响应一旦 begin 就无法再降级换通道；chat 失败在流内发 error 帧 +
    [DONE]，不改 HTTP 状态。功能/统计与正常流式分支等价。
    """
    # 进度读取器：sid 由 chat 的 on_session 回调在 session 建好后填入。
    # 只有 zhanlu 适配器会触发该回调；非 zhanlu 不会进这个函数。
    progress = [None]  # 用容器，回调闭包可写
    # session id 留一份给 finally：客户端提前断开时据此 abort 服务端的 agent 任务，
    # 否则旧任务会继续跑，与用户重试的新命令并行（实测 abort 可中断 agent 循环）。
    session_id = [None]  # 用容器，回调闭包可写
    # 整条流统一 id：进度帧与结果帧必须共用，否则 Trae 按 id 分组时
    # 每帧被当成不同消息、互相覆盖，思考过程始终只显示一行。
    stream_id = "chatcmpl-" + uuid.uuid4().hex[:12]
    # 双通道开关按当次请求的 adapter 读取：热重载重建池子后新 adapter 带新值，
    # 管理页保存即刻生效，无需重启进程。
    progress_as_content = bool(getattr(
        adapter, "progress_as_content", ZHANLU_PROGRESS_AS_CONTENT))

    def _on_session(sid):
        session_id[0] = sid
        log.info("zhanlu stream session: stream_id=%s sid=%s", stream_id, sid)
        try:
            progress[0] = ZhanluKiloProgress(sid)
        except Exception:  # noqa: BLE001
            progress[0] = None

    def _progress_frame(text):
        obj = {
            "id": stream_id,
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": _zhanlu_display_model(attempt_model),
            "choices": [{"index": 0, "delta": {"reasoning_content": text},
                         "finish_reason": None}],
        }
        return ("data: %s\n\n" % json.dumps(obj, ensure_ascii=False)).encode("utf-8")

    def _progress_content_frame(text):
        """进度走正文通道：Trae 正文区按 Markdown 多行渲染，看得到完整思考/执行过程。
        文本带专用标记包裹，适配器回传历史时剥离，不喂给 Kilo 污染上下文。"""
        obj = {
            "id": stream_id,
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": _zhanlu_display_model(attempt_model),
            "choices": [{"index": 0, "delta": {"content": text},
                         "finish_reason": None}],
        }
        return ("data: %s\n\n" % json.dumps(obj, ensure_ascii=False)).encode("utf-8")

    def _keepalive_content_frame(silent_sec, elapsed):
        """静默期补一帧有效 data: 事件，重置 Trae 云端约 300s 的无进展看门狗。

        文本包在 <!--zl-progress--> 标记块内：fingerprint() 与 _strip_progress()
        都会剥离，不污染对话指纹、不喂给 Kilo；Trae 正文区只多一段真实进度说明。
        只走 content 单通道，不设 pushed_reasoning，不影响最终 reasoning 去重。
        """
        text = (PROGRESS_FRAME_PREFIX
                + "[进度] 任务仍在运行，已静默 %.0f 秒、累计 %.0f 秒；"
                  "等待下一次执行事件（静默保活）。\n" % (silent_sec, elapsed)
                + PROGRESS_FRAME_SUFFIX)
        return _progress_content_frame(text)

    def _emit_progress(text):
        """推 reasoning_content；progress_as_content 开启时再补一路 content。"""
        yield _progress_frame(text)
        if progress_as_content:
            # 正文整段一帧发完（Trae 按 Markdown 拼接渲染，切片无收益只增帧）。
            # 首尾标记帧带换行隔离：围栏与注释独占行，避免代码块吞掉标记/黏行。
            yield _progress_content_frame(PROGRESS_FRAME_PREFIX)
            yield _progress_content_frame(_format_progress(text))
            yield _progress_content_frame(PROGRESS_FRAME_SUFFIX)

    chat_task = asyncio.ensure_future(
        run_in_threadpool(adapter.chat, attempt_body, stream=True,
                          on_session=_on_session, origin=origin))

    async def gen():
        usage_seen = {"prompt_tokens": 0, "completion_tokens": 0}
        completion_parts = []
        reasoning_parts = []
        recorded = [False]
        usage = {}
        # 输出速度窗口：只认最终结果的正文帧，进度/心跳/保活帧不计入。
        t_first_out = [None]
        t_last_out = [None]
        pushed_reasoning = [False]  # 实时进度是否已推过 reasoning（用于结果去重）
        # 静默保活间隔：0 关闭（只发 : ping）；adapter 未带该属性时用默认值。
        keepalive_sec = float(getattr(
            adapter, "silent_keepalive_sec", ZHANLU_SILENT_KEEPALIVE_DEFAULT))
        last_data = time.time()       # 上一次推出「有效 data: 帧」的时刻
        try:
            # 等待 chat：未完成时定时发心跳；asyncio.wait 不会抛 task 内部异常。
            # 每轮先 poll 会话库把新进度转成 reasoning_content 帧推给客户端。
            while not chat_task.done():
                done, _ = await asyncio.wait(
                    {chat_task}, timeout=ZHANLU_HEARTBEAT_INTERVAL)
                now = time.time()
                emitted = False
                pr = progress[0]
                if pr is not None:
                    try:
                        for text in pr.poll():
                            pushed_reasoning[0] = True
                            for frame_ in _emit_progress(text):
                                yield frame_
                                emitted = True
                    except Exception:  # noqa: BLE001 - 进度推送失败不影响主链路
                        pass
                if emitted:
                    last_data = now
                elif (keepalive_sec > 0 and not done
                      and now - last_data >= keepalive_sec):
                    yield _keepalive_content_frame(now - last_data, now - t0)
                    log.info("zhanlu silent keepalive: stream_id=%s sid=%s "
                             "silent=%.1fs elapsed=%.1fs",
                             stream_id, session_id[0], now - last_data, now - t0)
                    last_data = now
                if not done:
                    yield ZHANLU_HEARTBEAT_FRAME
            try:
                result, out_model, usage = chat_task.result()
            except UpstreamError as exc:
                adapter.record(False, error=exc.message, latency=time.time() - t0)
                pool.record_failure(adapter, exc)
                _diag_chain_fail(cid, attempt_model, exc.kind, exc.message,
                                 time.time() - t0, False, [cid], resolved)
                log_recent(cid, False, error=exc.message,
                           latency=time.time() - t0, resolved=resolved)
                recorded[0] = True
                err = {"error": {"message": exc.message, "type": exc.kind}}
                if resolved:
                    err["error"]["resolved"] = resolved
                yield ("data: %s\n\n" % json.dumps(err, ensure_ascii=False)).encode("utf-8")
                yield b"data: [DONE]\n\n"
                return
            except Exception as exc:  # noqa: BLE001
                adapter.record(False, error="%r" % exc, latency=time.time() - t0)
                pool.record_failure(adapter, UpstreamError("upstream_unavailable", "%r" % exc))
                _diag_chain_fail(cid, attempt_model, "upstream_unavailable",
                                 "%r" % exc, time.time() - t0, False, [cid], resolved)
                log_recent(cid, False, error="%r" % exc,
                           latency=time.time() - t0, resolved=resolved)
                recorded[0] = True
                err = {"error": {"message": "%r" % exc, "type": "upstream_unavailable"}}
                yield ("data: %s\n\n" % json.dumps(err, ensure_ascii=False)).encode("utf-8")
                yield b"data: [DONE]\n\n"
                return
            # 成功：熔断复位 + 会话亲和（与正常流式分支同口径）
            pool.record_success(adapter)
            pool.pin_key(key, (attempt_model, cid) if is_virtual else cid)
            latency = time.time() - t0
            # 最终 poll：把任务收尾前最后一批进度补齐（thinking/tool 完成态）。
            pr = progress[0]
            if pr is not None:
                try:
                    for text in pr.poll():
                        pushed_reasoning[0] = True
                        for frame_ in _emit_progress(text):
                            yield frame_
                except Exception:  # noqa: BLE001
                    pass
            usage_seen["prompt_tokens"] = usage.get("prompt_tokens") or 0
            usage_seen["completion_tokens"] = usage.get("completion_tokens") or 0
            # 若实时进度推过思考，剔除结果里重复的 reasoning 帧；统计口径不变。
            # 打字机：最终结果帧按固定间隔 flush，制造逐字节奏。适配器按
            # typewriter_cps 切成小 delta，这里每帧 await 一次让 Starlette 分次写。
            # 只作用于结果帧，进度/保活帧不经过；内容、token 统计口径完全不变。
            tw_cps = float(getattr(adapter, "typewriter_cps", 0) or 0)
            tw_gap = float(getattr(adapter, "typewriter_frame_sec", 0.05) or 0.05)
            for out_chunk in _zhanlu_filter_chunks(
                    result, pushed_reasoning[0], usage_seen,
                    completion_parts, reasoning_parts,
                    display_model=_zhanlu_display_model(attempt_model),
                    stream_id=stream_id):
                yield out_chunk
                if _is_zhanlu_text_frame(out_chunk):
                    now_out = time.time()
                    if t_first_out[0] is None:
                        t_first_out[0] = now_out
                    t_last_out[0] = now_out
                if tw_cps > 0 and _is_zhanlu_text_frame(out_chunk):
                    await asyncio.sleep(tw_gap)
        finally:
            # 关闭进度读取器的只读连接。
            if progress[0] is not None:
                try:
                    progress[0].close()
                except Exception:  # noqa: BLE001
                    pass
            # 客户端提前断开时取消后台 task，避免 asyncio task 泄漏。
            # 诊断日志：只有 SSE 生成器真的被 Starlette 关闭（客户端 TCP 断开）
            # 才会走这里；Trae 点"结束对话"但没关 HTTP 连接时不会进 finally。
            if not chat_task.done():
                log.info(
                    "zhanlu SSE disconnect: stream_id=%s sid=%s model=%s elapsed=%.1fs"
                    " -> cancel chat + abort",
                    stream_id, session_id[0], attempt_model, time.time() - t0)
                # 客户端断开：本请求没有结算，归还半开探针（对应 breaker_allow 消耗）。
                if hasattr(pool, "release_probe"):
                    pool.release_probe(cid)
                chat_task.cancel()
                # 仅取消 asyncio 包装不够：线程池里的 adapter.chat 仍在等 zl.exe，
                # Kilo 已下发的命令会继续跑，与用户重试的新命令并行。用 sid 调
                # zl 的 abort 端点真正中断 agent 循环（5s 短超时，异常已吞）。
                # 同步调用放在 finally 尾，abort 不影响本链路已产出的帧与统计。
                if session_id[0] and hasattr(adapter, "abort_session"):
                    try:
                        abort_ok = adapter.abort_session(session_id[0])
                        log.info("zhanlu abort called: sid=%s ok=%s",
                                 session_id[0], abort_ok)
                    except Exception as exc:  # noqa: BLE001 - abort 失败不影响主链路
                        log.warning("zhanlu abort exception: sid=%s err=%r",
                                    session_id[0], exc)
                else:
                    log.warning("zhanlu abort skipped: sid=%s has_method=%s",
                                session_id[0], hasattr(adapter, "abort_session"))
            if not recorded[0]:
                estimated = False
                if (not usage_seen["prompt_tokens"]
                        and not usage_seen["completion_tokens"]):
                    try:
                        prompt_src = [body.get("messages") or []]
                        if body.get("tools"):
                            prompt_src.append(body["tools"])
                        usage_seen["prompt_tokens"] = estimate_tokens(
                            json.dumps(prompt_src, ensure_ascii=False))
                        # 去重拒绝轮的提示文本是本地构造、未调用模型，不能估算成
                        # completion token；prompt 仍按原逻辑估算（与历史口径一致）。
                        if not usage.get("_dedup"):
                            usage_seen["completion_tokens"] = estimate_tokens(
                                "".join(completion_parts))
                        estimated = True
                    except Exception:
                        pass
                if t_first_out[0] is not None and t_last_out[0] is not None:
                    # Kilo 的最终帧可能一次给全；给一个 50ms 地板避免除零。
                    gen_sec = max(0.05, t_last_out[0] - t_first_out[0])
                else:
                    gen_sec = max(0.0, time.time() - t0)
                output_tps = _output_tps(usage_seen["completion_tokens"], gen_sec)
                adapter.record(True, latency=gen_sec,
                               prompt_tokens=usage_seen["prompt_tokens"],
                               completion_tokens=usage_seen["completion_tokens"])
                log_recent(cid, True,
                           prompt=usage_seen["prompt_tokens"],
                           completion=usage_seen["completion_tokens"],
                           latency=gen_sec, resolved=resolved,
                           estimated=estimated,
                           msg_id=usage.get("_msg_id") or "",
                           output_tps=output_tps)
                try:
                    rc_trace.record(RC_TRACE_PATH, {
                        "phase": "out", "ts": time.time(),
                        "time": time.strftime("%H:%M:%S"),
                        "fp": rc_trace.fingerprint("".join(completion_parts)),
                        "rc_len": sum(len(x) for x in reasoning_parts),
                        "resolved": str(resolved or "")[:120],
                    })
                except Exception:  # noqa: BLE001
                    pass
                recorded[0] = True

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "X-Bridge-Source": cid,
        "X-Bridge-Via": "zhanlu-heartbeat",
        "Access-Control-Allow-Origin": "*",
    }
    headers.update(virtual_headers)
    return StreamingResponse(gen(), media_type="text/event-stream", headers=headers)


# ---------------------------------------------------------------- 健康


@router.get("/healthz")
async def healthz(request: Request):
    # 托盘每 3 秒靠它判活，必须毫秒级返回：绝不调 pool.snapshot() 遍历适配器
    # 做 list_models()/health()——zhanlu_kilo 的元数据可达 9MB、20s，一旦把
    # healthz 卡超时，托盘 should_heal 就判「已停止」并自愈重启（2026-12-30）。
    pool = request.app.state.pool
    adapters = getattr(pool, "adapters", ()) or ()
    hc = pool.health_monitor.describe() if pool.health_monitor else None
    down = set((hc or {}).get("down") or ())
    return {
        "status": "ok",
        "service": "llm-api-pool",
        "channels": len(adapters),
        "channels_ok": sum(1 for a in adapters if getattr(a, "cid", None) not in down),
        "pool": {
            "fail_threshold": pool.fail_threshold,
            "cooldown": pool.cooldown,
        },
        "health_check": hc,
        "time": int(time.time()),
    }


# ---------------------------------------------------------------- 模型聚合


def aggregate_models(pool) -> list:
    """对外模型列表。模型身份 = 模型名 + 供应商（通道），不是仅靠模型名。

    资源池（model_pool）非空时是**严格白名单**：只列池内启用的模型，
    且每个 (模型, 供应商) 组合都是独立条目，id = "模型名@供应商"。
    同一模型名由多个供应商提供 = 多个独立模型，不存在"裸 id 走 auto 首选"。
    资源池为空（老配置 / 尚未配置）时列全部通道模型，裸 id + @cid 变体，保持兼容。
    """
    providers = {}   # id -> [(cid, model_dict), ...]，按通道优先级顺序
    order = []       # 维持首次出现顺序
    for a in pool.adapters:
        # 供应商配置停用，或主动检测判定网络不可达 -> 其下模型同步对外不可用
        if not pool.is_usable(a):
            continue
        for m in a.list_models():
            mid = m.get("id")
            if not mid:
                continue
            if mid not in providers:
                providers[mid] = []
                order.append(mid)
            providers[mid].append((a.cid, m))

    pool_map = getattr(pool, "model_pool", {}) or {}
    if pool_map:
        # 白名单以资源池为准：池内登记的模型即使适配器未静态上报也要展示
        # （如 official 上游清单已变为 flash/v4-pro，适配器内置列表还没跟上）。
        # dict 的插入顺序即管理页拖动顺序。
        allowed_order = []
        for mid, item in pool_map.items():
            wanted = list(item.get("providers") or [])
            # providers 为空 = 该模型没有任何可用供应商（与 pool_providers_for 返回 [] 一致），
            # 必须从白名单里剔除：否则会出现"/v1/models 列得出、调用却报未登记"的错位。
            entries = [x for x in providers.get(mid, []) if x[0] in wanted]
            if not entries and wanted:
                # 适配器没上报，但池内登记的通道存在且启用 -> 合成最小描述
                for cid in wanted:
                    adapter = pool.by_id(cid)
                    if adapter and pool.is_usable(adapter):
                        entries.append((cid, {
                            "id": mid, "object": "model", "owned_by": cid, "created": 0,
                        }))
            if entries:
                providers[mid] = entries
                allowed_order.append(mid)
        order = allowed_order

    if pool_map:
        # 严格白名单：每个 (模型, 供应商) 组合是一个独立模型，id 带 @供应商。
        # 顺序 = 资源池拖动顺序 × 池内登记的供应商顺序。
        merged = []
        for mid in order:
            entry = pool_map.get(mid) or {}
            entries = providers[mid]
            wanted = list(entry.get("providers") or [])
            rank = {cid: i for i, cid in enumerate(wanted)}
            entries = sorted(entries, key=lambda x: (rank.get(x[0], 10 ** 6), x[0]))
            # 模型级检测判下架/持续失败时，该 (模型, 供应商) 不对外暴露
            entries = [x for x in entries if pool.is_model_usable(mid, x[0])]
            for cid, m in entries:
                item = dict(m)
                item["id"] = "%s%s%s" % (mid, MODEL_CID_SEP, cid)
                item["owned_by"] = cid
                item["channel"] = cid
                # 实测窗口优先于适配器内置表：前者来自上游报错，后者多为手写。
                if entry.get("context_length"):
                    item["context_length"] = entry["context_length"]
                    item["context_source"] = "measured"
                merged.append(item)
        return _virtual_model_entries(pool) + merged

    # 兼容模式（资源池未配置）：裸 id + 多供应商时生成 @cid 变体
    merged = []
    for mid in order:
        entries = providers[mid]
        bare = dict(entries[0][1])   # 裸 id 沿用最高优先级通道的原始描述
        bare["channel"] = entries[0][0]
        merged.append(bare)
        if len(entries) > 1:
            for cid, m in entries:
                variant = dict(m)
                variant["id"] = "%s%s%s" % (mid, MODEL_CID_SEP, cid)
                variant["owned_by"] = cid
                variant["channel"] = cid
                merged.append(variant)
    return _virtual_model_entries(pool) + merged


def _router_context_min(pool, router, specs):
    """该虚拟池候选自己的实测窗口最小值；没有任何实测值返回 None。

    只看本池候选：候选自带 context_length 优先，缺失时回退资源池条目。
    不能拿整个 model_pool 的最小值——不在本池候选里的模型（如只属于
    mobilework 的 389120 窗口）会把 coding-plan 的 1048576 拖低，
    客户端据此算压缩点会远早于真实窗口。
    """
    pool_map = getattr(pool, "model_pool", {}) or {}
    cand_ctx = {}
    for c in (getattr(router, "candidates", None) or []):
        if isinstance(c, dict) and c.get("model") and c.get("context_length"):
            cand_ctx[str(c.get("model"))] = c.get("context_length")
    measured = []
    for model, _provs in specs or []:
        v = cand_ctx.get(str(model))
        if not v:
            item = pool_map.get(model)
            if isinstance(item, dict):
                v = item.get("context_length")
        if isinstance(v, int) and v > 0:
            measured.append(v)
    return min(measured) if measured else None


def _virtual_model_entries(pool):
    """全部启用的虚拟地址池对外描述（内置 auto_router + 自定义池）。"""
    routers = getattr(pool, "virtual_routers", None)
    routers = routers() if callable(routers) else []
    if not routers:
        # 兼容未挂载 virtual_routers 的老池对象
        legacy = getattr(pool, "auto_router", None)
        routers = [legacy] if legacy is not None else []
    out = []
    seen = set()
    for router in routers:
        if not getattr(router, "enabled", False):
            continue
        try:
            specs = router._candidate_specs()
        except Exception:  # noqa: BLE001 选路配置异常不该挡住模型列表
            specs = []
        if not specs or router.id in seen:
            continue
        seen.add(router.id)
        entry = {
            "id": router.id,
            "object": "model",
            "created": 0,
            "owned_by": "llm-api-pool",
            "channel": None,
            "virtual": True,
            "description": "虚拟地址池：按该池策略从登记模型中挑选/轮换真实模型",
        }
        # 虚拟池可能落到本池任一候选；对外报本池候选实测窗口最小值才不会误导客户端。
        min_ctx = _router_context_min(pool, router, specs)
        if min_ctx is not None:
            entry["context_length"] = min_ctx
            entry["context_source"] = "measured-min"
        out.append(entry)
    return out


@router.get("/v1/models")
def models(request: Request):
    # 模型列表不需要鉴权（客户端连接前要先用它发现模型）
    pool = request.app.state.pool
    data = aggregate_models(pool)
    # Claude Code 也会拉 /v1/models（带 anthropic-version 头），它认 Anthropic 的
    # {data:[{type,id,display_name,created_at}],has_more,first_id,last_id} 形态；
    # 不带该头的既有 OpenAI 客户端仍拿到 {object:"list",data:[...]}。
    if request.headers.get("anthropic-version"):
        resp = JSONResponse(ac.models_list(data))
        return _cors(resp)
    resp = JSONResponse({"object": "list", "data": data})
    return _cors(resp)


# ---------------------------------------------------------------- 状态


@router.get("/v1/status")
def status(request: Request):
    _check_auth(request)
    pool = request.app.state.pool
    return _cors(JSONResponse(pool.snapshot()))


# ---------------------------------------------------------------- 对话


@router.post("/v1/chat/completions")
async def chat_completions(request: Request):
    _check_auth(request)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Body must be a JSON object")
    return await _serve_chat(request, body)


async def _serve_chat(request: Request, body: dict):
    """对话主链路（OpenAI 入口与 Anthropic 兼容入口共用）。

    body 是 OpenAI 形态的请求体；返回 OpenAI 形态的 Response
    （JSONResponse 或 text/event-stream 的 StreamingResponse）。
    """
    stream = bool(body.get("stream", False))
    client_ip = request.client.host if request.client else ""
    # 在请求刚进来时解析来源进程：此时客户端 socket 还在，晚一步可能已断开。
    # 测试夹具可能没挂 origin_resolver，用模块级实例兜底。
    resolver = getattr(request.app.state, "origin_resolver", DEFAULT_ORIGIN_RESOLVER)
    try:
        origin = resolver.resolve(client_ip,
                                  getattr(request.client, "port", 0) if request.client else 0,
                                  request.url.port or 0)
    except Exception:
        origin = {"name": "-", "kind": "unknown"}
    pool = request.app.state.pool

    raw_model = (body.get("model") or "").strip()
    # 虚拟地址池：内置 auto_router + 自定义池，按对外模型 ID 找对应池。
    # 池不绑定供应商，由服务端按该池策略/候选从资源池挑真实模型；
    # 它自身不参与 (模型, 供应商) 白名单校验，候选都来自池内登记。
    virtual_router = pool.virtual_router(raw_model)
    is_virtual = virtual_router is not None
    if is_virtual:
        explicit = (body.get("pool_channel") or "").strip()
        if explicit:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "虚拟模型 %s 会自动选供应商，不能同时指定 pool_channel=%s；"
                          "要固定供应商请用 模型@供应商" % (raw_model, explicit),
                          "type": "channel_conflict"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        chain_decision = virtual_router.build_chain(client_ip, body=body)
        base_model, cid_hint = "", None
    else:
        # 解析 "model@cid"：显式指定该模型走哪个通道（多提供商同 id 消歧）。
        # 语义等同 pool_channel：绕过熔断、直达目标通道；失败不降级到其他通道。
        base_model, cid_hint = parse_model_ref(raw_model)

    # 显式 @供应商先校验目标本身：配置停用 / 网络不可达要给出明确原因，
    # 不要被下面的白名单过滤成笼统的 unavailable_model。
    if cid_hint:
        target = pool.by_id(cid_hint)
        if target is None or not target.enabled:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型后缀指定了未知或已停用的通道 %r，可用通道：%s"
                          % (cid_hint, ", ".join(a.cid for a in pool.adapters)),
                          "type": "unknown_channel"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if not pool.is_reachable(cid_hint):
            h = pool.health_snapshot(cid_hint) or {}
            resp = JSONResponse(status_code=503, content={
                "error": {"message": "供应商 %r 网络不可达，其下模型已同步停用%s"
                          % (cid_hint, "（%s）" % h.get("detail") if h.get("detail") else ""),
                          "type": "channel_unavailable"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if not target.supports_model(base_model):
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "通道 %r 不支持模型 %r" % (cid_hint, base_model),
                          "type": "model_not_supported"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        explicit = (body.get("pool_channel") or "").strip()
        if explicit and explicit != cid_hint:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型后缀 @%s 与 pool_channel=%s 冲突"
                          % (cid_hint, explicit), "type": "channel_conflict"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)

    # 资源池严格白名单：池非空时只允许池内登记的 (模型, 供应商) 组合。
    # 同一模型多供应商 = 各自独立模型，必须带 @供应商 显式区分。
    pool_providers = None if is_virtual else pool.pool_providers_for(base_model)
    if pool_providers is not None:
        if not pool_providers:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 未在资源池登记，不可用" % base_model,
                          "type": "unavailable_model"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if cid_hint:
            if cid_hint not in pool_providers:
                resp = JSONResponse(status_code=400, content={
                    "error": {"message": "模型 %r 的供应商 %r 未在资源池登记，"
                              "已登记：%s" % (base_model, cid_hint,
                                          ", ".join(pool_providers) or "（无）"),
                              "type": "unavailable_model"},
                }, headers={"X-Bridge-Source": "none"})
                return _cors(resp)
        elif len(pool_providers) > 1:
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 由多个供应商提供，请用 模型@供应商 指定：%s"
                          % (base_model, ", ".join(
                              "%s@%s" % (base_model, c) for c in pool_providers)),
                          "type": "ambiguous_model"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)

    # 显式指定模型却发了它不支持的模态：直接给明确错误，别把参数丢给上游
    # 换一句「xxx is not a multimodal model」再兜回来。
    needed = request_modalities(body.get("messages")) - {"text"}
    if not is_virtual and needed:
        missing = needed - pool.model_capabilities(base_model)
        if missing:
            cap_label = {"image": "图形", "audio": "音频", "video": "视频"}
            names = "、".join(cap_label.get(c, c) for c in sorted(missing))
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 不支持 %s 输入；请换用支持该能力的模型"
                          % (base_model, names),
                          "type": "modality_not_supported"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)
        if "image" in needed and has_data_uri_image(body.get("messages")) \
                and not pool.model_supports_data_uri_image(base_model):
            resp = JSONResponse(status_code=400, content={
                "error": {"message": "模型 %r 只接受 http(s) 图片 URL，"
                          "不支持内联 data URI 图片" % base_model,
                          "type": "modality_not_supported"},
            }, headers={"X-Bridge-Source": "none"})
            return _cors(resp)

    # 选路用原始 model（含 @cid）作亲和键，避免 @cid 请求污染裸模型的亲和；
    # 注入 pool_channel 让 build_chain 走既有强制通道分支。
    # 裸名的白名单限制由 pool.available() 处理，保留熔断/降级语义。
    route_body = body
    if cid_hint:
        route_body = dict(body)
        route_body["pool_channel"] = cid_hint

    if not is_virtual:
        chain_decision = pool.build_chain(route_body, client_ip=client_ip)
    if not chain_decision["ok"]:
        etype = chain_decision.get("error_type", "unknown")
        status_code = {
            "no_available_channel": 503,
            "channel_unavailable": 503,
            "unknown_channel": 400,
        }.get(etype, 502)
        resp = JSONResponse(status_code=status_code, content={
            "error": {"message": chain_decision["error"], "type": etype},
        }, headers={"X-Bridge-Source": "none"})
        return _cors(resp)

    chain = chain_decision["chain"]
    via = chain_decision["via"]
    key = chain_decision["key"]
    forced = chain_decision.get("forced", False)
    chain_models = chain_decision.get("chain_models") or [base_model] * len(chain)

    # 调适配器时用裸模型名：上游不认识 @cid 后缀；虚拟模型则用本轮选中的真实模型。
    # 流式请求主动向上游要 usage：多数 OpenAI 兼容端点默认不发统计帧，客户端
    # （如 trae-cn）也不带 stream_options，管理页 token 就全是 0。
    call_body = body
    if stream and not body.get("stream_options"):
        call_body = dict(body)
        call_body["stream_options"] = {"include_usage": True}
    if cid_hint:
        call_body = dict(call_body)
        call_body["model"] = base_model

    model = raw_model

    # 虚拟模型应答附加头：让客户端/管理页看得到实际落在哪个真实模型上
    virtual_headers = {}
    if is_virtual:
        virtual_headers["X-Bridge-Virtual-Model"] = raw_model

    # 最近请求记录（管理页展示）
    # 虚拟模型附上本轮选路的模态与淘汰原因，便于解释「同一对话为何换了模型」
    routing = chain_decision.get("routing") if is_virtual else None

    def _log_recent(source, ok, error="", prompt=0, completion=0, latency=0.0,
                    resolved="", estimated=False, msg_id="", output_tps=0.0):
        extra = {}
        if ok:
            try:
                if float(output_tps or 0) > 0:
                    extra["output_tps"] = round(float(output_tps), 1)
            except (TypeError, ValueError):
                pass
        # MobileWork 的官方轮次ID：管理页与官方平台「消耗明细」按它一一对账。
        if msg_id:
            extra["msg_id"] = msg_id
        if routing:
            extra["modalities"] = routing.get("modalities") or ["text"]
            extra["data_uri"] = bool(routing.get("data_uri"))
            extra["skips"] = ["%s@%s：%s" % (s["model"], s["cid"], s["reason"])
                              for s in routing.get("skipped", [])]
            if routing.get("pinned"):
                extra["pinned"] = routing["pinned"]
                if routing.get("pinned_model"):
                    extra["pinned_model"] = routing["pinned_model"]
            if routing.get("affinity_miss"):
                extra["affinity_miss"] = routing["affinity_miss"]
            if routing.get("preferred_first"):
                extra["preferred_first"] = list(routing["preferred_first"])
            dyn = routing.get("dynamic") or {}
            if dyn.get("losses"):
                extra["rank_losses"] = list(dyn["losses"])
            if dyn.get("frozen"):
                extra["rank_frozen"] = dyn["frozen"]
        # 降级留痕：via 是决策链首，source 是实际成功通道；两者不同即发生过
        # 链首失败→切换。旧记录两列分属不同阶段，看着像错位，这里显式标注。
        if ok and via and source and source != via:
            extra["fallback_from"] = via
        try:
            request.app.state.recent_buffer.add(
                source=source, via=via, ok=ok, error=error,
                model=model, resolved=resolved, prompt_tokens=prompt,
                completion_tokens=completion, tokens_estimated=bool(estimated),
                caller=origin.get("name", "-"), caller_kind=origin.get("kind", "unknown"),
                latency=round(latency, 2), **extra)
        except Exception:
            pass
        # 真实模型名：虚拟模型取 resolved 里的名字，与健康度/选路同口径。
        # 额度耗尽时链首失败会走 source=none 兜底，此时 resolved 形如
        # "MiniMax-M3@minimax"，要靠它带出的 cid 把额度状态记到对应模型上；
        # 否则失败被丢掉，状态页会一直显示正常。
        stat_model, stat_hint = parse_model_ref(resolved or base_model)
        # 直接指定 "模型@供应商" 时链首失败不会回填 resolved，hint 在 raw_model 里。
        stat_hint = stat_hint or cid_hint
        stat_channel = source if source and source != "none" else (stat_hint or "")
        # 历史累计 token：只在成功且有 token 时入账。账本挂在 app.state，
        # 与管理页「重置统计」联动，但不受热重载重建 pool 影响。
        # 按 (真实模型, 供应商) 同时记明细，虚拟模型的 token 不挂在虚拟名上。
        if ok and (prompt or completion):
            try:
                ledger = getattr(request.app.state, "token_ledger", None)
                if ledger is not None:
                    ledger.add(prompt, completion, estimated=bool(estimated),
                               model=stat_model, channel=stat_channel)
            except Exception:  # noqa: BLE001 记账失败不能影响请求
                pass
        # 喂给模型级健康检测：按 (模型, 供应商) 累计真实调用成功率。
        # 虚拟模型用 resolved 里的真实模型名；source=none 不算样本。
        try:
            mh = getattr(request.app.state, "model_health", None)
            # source=none 只补额度失败：普通失败不知道是哪个通道，不算样本；
            # 额度错误是账户级事实，resolved 带出的 cid 足以归集。
            if mh is not None and stat_channel and (
                    source != "none" or is_quota_exhausted(error)):
                mh.record_call(stat_model, stat_channel, ok,
                               error=error, latency=latency)
        except Exception:
            pass

    # 候选编排：初始链 → 同通道重试（上游不可用）→ 轮换回退（资源池其它模型）。
    # 同通道重试次数由 pool.same_channel_retries 控制（默认 1 次）；全部候选
    # 都失败才把错误返回客户端，期间有可用模型则对话自动续上。
    planner = _CandidatePlanner(
        pool, chain, chain_models, base_model, is_virtual=is_virtual,
        client_ip=client_ip, body=body, router=virtual_router)
    acq_task = asyncio.ensure_future(_attempt_candidates(
        pool, planner, call_body, body, is_virtual, forced, key,
        _log_recent, origin, stream))

    def _stream_headers(source, outcome=None):
        headers = {
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "X-Bridge-Source": source,
            "X-Bridge-Via": via,
            "Access-Control-Allow-Origin": "*",
        }
        if outcome is not None and outcome.get("resolved"):
            headers["X-Bridge-Resolved-Model"] = outcome["resolved"]
        headers.update(virtual_headers)
        return headers

    def _kilo_response(outcome):
        return _zhanlu_stream_with_heartbeat(
            outcome["adapter"], outcome["attempt_body"],
            outcome["attempt_model"], outcome["cid"], outcome["resolved"],
            _with_resolved(virtual_headers, outcome["resolved"]), body,
            outcome["t0"], outcome["pool"], outcome["key"],
            outcome["is_virtual"], outcome["log_recent"], origin=origin)

    def _stream_error_frames(outcome):
        err = {"message": outcome.get("error") or "上游失败",
               "type": outcome.get("etype") or "all_upstreams_failed"}
        if outcome.get("resolved"):
            err["resolved"] = outcome["resolved"]
        yield ("data: %s\n\n" % json.dumps({"error": err}, ensure_ascii=False)).encode("utf-8")
        yield b"data: [DONE]\n\n"

    def _discard_outcome(task):
        """流式慢路径被取消/中断时收尾：未完成的编排任务取消，已拿到但未消费的上游迭代器关闭。"""
        try:
            if not task.done():
                task.cancel()
                return
            if task.cancelled() or task.exception() is not None:
                return
            oc = task.result()
        except Exception:  # noqa: BLE001
            return
        if oc.get("kind") == "ok":
            closer = getattr(oc.get("result"), "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception:  # noqa: BLE001
                    pass

    if stream:
        # 给快速响应留宽限：宽限内完成就保持原有状态码语义；超过宽限先返回
        # SSE 响应并在流内定时发 : ping 保活，后台继续重试/轮换，客户端不会
        # 因为上游慢或超时（Trae ~90s 读超时）先断开。
        done, _ = await asyncio.wait({acq_task}, timeout=STREAM_ACQUIRE_GRACE)
        if done:
            outcome = acq_task.result()
            if outcome["kind"] == "kilo_stream":
                return await _kilo_response(outcome)
            if outcome["kind"] == "error":
                resp = JSONResponse(status_code=outcome["status"],
                                    content=outcome["content"],
                                    headers=outcome["headers"])
                return _cors(resp)
            return StreamingResponse(
                _relay_stream_chunks(outcome, body, _log_recent),
                media_type="text/event-stream",
                headers=_stream_headers(outcome["cid"], outcome))

        async def slow_gen():
            task = acq_task
            try:
                # 进入慢路径立即发一帧 : ping（宽限到期即有首字节，约 20s 而非
                # 宽限+心跳间隔 35s），把客户端读超时计时器尽早重置。
                yield ZHANLU_HEARTBEAT_FRAME
                while not task.done():
                    await asyncio.wait({task}, timeout=ZHANLU_HEARTBEAT_INTERVAL)
                    if not task.done():
                        yield ZHANLU_HEARTBEAT_FRAME
            except asyncio.CancelledError:
                _discard_outcome(task)
                raise
            except Exception as exc:  # noqa: BLE001 兜底：编排异常也在流内报错
                err = {"error": {"message": "%r" % exc,
                                 "type": "upstream_unavailable"}}
                yield ("data: %s\n\n" % json.dumps(err, ensure_ascii=False)).encode("utf-8")
                yield b"data: [DONE]\n\n"
                return
            try:
                outcome = task.result()
            except Exception as exc:  # noqa: BLE001 编排任务异常（按上游不可用处理）
                err = {"error": {"message": "%r" % exc,
                                 "type": "upstream_unavailable"}}
                yield ("data: %s\n\n" % json.dumps(err, ensure_ascii=False)).encode("utf-8")
                yield b"data: [DONE]\n\n"
                return
            if outcome["kind"] == "kilo_stream":
                resp = await _kilo_response(outcome)
                async for frame in resp.body_iterator:
                    yield frame
                return
            if outcome["kind"] == "error":
                for frame in _stream_error_frames(outcome):
                    yield frame
                return
            async for chunk in _relay_stream_chunks(outcome, body, _log_recent):
                yield chunk

        async def slow_gen_guarded():
            try:
                async for frame in slow_gen():
                    yield frame
            finally:
                _discard_outcome(acq_task)

        return StreamingResponse(
            slow_gen_guarded(), media_type="text/event-stream",
            headers=_stream_headers("auto"))

    # 非流式：同步等待编排结果（状态码与旧行为一致：4xx 400 / 全失败 502）。
    outcome = await acq_task
    if outcome["kind"] == "error":
        resp = JSONResponse(status_code=outcome["status"],
                            content=outcome["content"],
                            headers=outcome["headers"])
        return _cors(resp)
    adapter = outcome["adapter"]
    cid = outcome["cid"]
    resolved = outcome["resolved"]
    usage = outcome.get("usage") or {}
    latency = outcome["latency"]
    output_tps = _output_tps(usage.get("completion_tokens"), latency)
    adapter.record(True, latency=latency,
                   prompt_tokens=usage.get("prompt_tokens"),
                   completion_tokens=usage.get("completion_tokens"))
    _log_recent(cid, True,
                prompt=usage.get("prompt_tokens") or 0,
                completion=usage.get("completion_tokens") or 0,
                latency=latency, resolved=resolved,
                msg_id=usage.get("_msg_id") or "",
                output_tps=output_tps)
    try:
        _msg = ((outcome["result"] or {}).get("choices") or [{}])[0].get("message") or {}
        _v = rc_trace.response_view(_msg)
        rc_trace.record(RC_TRACE_PATH, {
            "phase": "out", "ts": time.time(),
            "time": time.strftime("%H:%M:%S"),
            "fp": _v["fp"], "rc_len": _v["rc_len"],
            "resolved": str(resolved or "")[:120],
        })
    except Exception:  # noqa: BLE001
        pass
    headers = {"X-Bridge-Source": cid, "X-Bridge-Via": via}
    if output_tps > 0:
        headers["X-Output-Tps"] = "%.1f" % output_tps
    if resolved:
        headers["X-Bridge-Resolved-Model"] = resolved
    headers.update(virtual_headers)
    resp = JSONResponse(content=outcome["result"], headers=headers)
    return _cors(resp)

# ---------------------------------------------------------------- 根


# ---------------------------------------------------------------- Anthropic 兼容（Claude Code）


def _anthropic_conf(request: Request) -> dict:
    cfg = getattr(request.app.state, "config", None) or {}
    conf = cfg.get("anthropic_compat") or {}
    return conf if isinstance(conf, dict) else {}


def _anthropic_disabled(request: Request):
    """兼容层被显式关掉（enabled=false）时返回 403 响应，否则 None。"""
    conf = _anthropic_conf(request)
    if conf.get("enabled") is False:
        return JSONResponse(status_code=403,
                            content=ac.error_body(403,
                                                  "anthropic_compat 已停用"
                                                  "（管理页「基础设置 → Anthropic 兼容」开启）",
                                                  "permission_error"))
    return None


def _pick_model(requested, conf, pool):
    """Claude Code 传来的 model -> 本池可用的真实/虚拟模型名。

    顺序：model_aliases 精确映射 → 本身就是本池可用的模型（虚拟池/资源池登记/
    @通道 形式）→ 配置的 default_model → 原样透传（交给上游报错）。
    """
    req = str(requested or "").strip()
    alias = (conf.get("model_aliases") or {})
    if req and isinstance(alias, dict) and alias.get(req):
        return str(alias[req]).strip()
    if req:
        if pool.virtual_router(req) is not None:
            return req
        base, cid = parse_model_ref(req)
        if base:
            if cid:
                # "模型@通道"：目标通道存在且支持就放行，由主链路校验细节
                target = pool.by_id(cid)
                if target is not None and target.enabled and target.supports_model(base):
                    return req
            else:
                providers = pool.pool_providers_for(base)
                if providers is None:      # 资源池为空（兼容模式）
                    return req
                if providers:              # 资源池登记的可用模型
                    return req
    dflt = str(conf.get("default_model") or "").strip()
    if dflt:
        return dflt
    # 没配别名也没配默认模型：Claude Code 发来的 claude-sonnet-4-5 之类在本池
    # 必然不存在，落到内置 auto-router（若启用）最省事——开箱即用。
    auto = getattr(pool, "auto_router", None)
    if auto is not None and getattr(auto, "enabled", False) and getattr(auto, "id", ""):
        return str(auto.id)
    # 连 auto-router 都没开：挑资源池里第一个只有唯一可用供应商的模型兜底，
    # 至少让 Claude Code 默认发来的模型名能跑通（多供应商裸名会 ambiguous_model）。
    try:
        for mid in (getattr(pool, "model_pool", {}) or {}):
            provs = pool.pool_providers_for(mid)
            if provs and len(provs) == 1:
                return str(mid)
    except Exception:  # noqa: BLE001
        pass
    return req


async def _anthropic_wrap(resp, model, input_tokens=0):
    """把 _serve_chat 返回的 OpenAI 形态 Response 包成 Anthropic 形态。"""
    status = int(getattr(resp, "status_code", 200) or 200)
    if isinstance(resp, StreamingResponse):
        translator = ac.AnthropicStreamTranslator(
            model, fallback_input_tokens=input_tokens)
        inner = resp.body_iterator
        inner_headers = dict(resp.headers or {})

        async def gen():
            for out in translator.start():
                yield out
            try:
                # 不提前 break：让内层 _relay_stream_chunks 自然走到 finally，
                # token / 最近请求统计才会落账（translator 收尾后 feed 自行忽略剩余帧）。
                async for chunk in inner:
                    if isinstance(chunk, str):
                        chunk = chunk.encode("utf-8")
                    for out in translator.feed(chunk):
                        yield out
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 流中断：发 error 事件即止
                for out in translator.error("api_error", "上游流中断：%r" % exc):
                    yield out
                return
            finally:
                closer = getattr(inner, "aclose", None)
                if callable(closer):
                    try:
                        await closer()
                    except Exception:  # noqa: BLE001
                        pass
            if not translator._done:
                for out in translator.finish():
                    yield out

        headers = {k: v for k, v in inner_headers.items()
                   if k.lower() in ("x-bridge-source", "x-bridge-via",
                                    "x-bridge-resolved-model",
                                    "x-bridge-virtual-model",
                                    "x-output-tps", "access-control-allow-origin")}
        headers["Cache-Control"] = "no-cache"
        headers["X-Accel-Buffering"] = "no"
        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers=headers)

    # 非流式：JSONResponse（成功或错误）
    raw = getattr(resp, "body", b"") or b""
    try:
        data = json.loads(raw.decode("utf-8")) if raw else {}
    except Exception:
        data = {}
    headers = {k: v for k, v in (resp.headers or {}).items()
               if k.lower() in ("x-bridge-source", "x-bridge-via",
                                "x-bridge-resolved-model",
                                "x-bridge-virtual-model",
                                "x-output-tps", "access-control-allow-origin")}
    headers["access-control-allow-origin"] = "*"
    if status >= 400 or ("error" in data and "choices" not in data):
        err = data.get("error") if isinstance(data.get("error"), dict) else {}
        msg = err.get("message") or (str(data)[:300] if data else "上游失败")
        attempted = err.get("attempted")
        if isinstance(attempted, list) and attempted:
            msg = "%s（已尝试：%s）" % (msg, ", ".join(str(x) for x in attempted))
        return JSONResponse(status_code=status,
                            content=ac.error_body(status, msg),
                            headers=headers)
    msg = ac.openai_to_anthropic(data, model=model)
    return JSONResponse(content=msg, headers=headers)


def _anthropic_auth(request: Request):
    """Anthropic 入口鉴权：失败返回 Anthropic error 响应，成功返回 None。"""
    try:
        _check_auth(request)
    except HTTPException as exc:
        if exc.status_code == 401:
            return JSONResponse(status_code=401,
                                content=ac.error_body(401, str(exc.detail)))
        raise
    return None


@router.post("/v1/messages")
async def anthropic_messages(request: Request):
    """Anthropic Messages API 兼容入口（Claude Code 用）。

    把 Anthropic 请求翻译成 OpenAI 请求后交给 _serve_chat 走同一套
    选路/熔断/资源池/虚拟模型/token 统计，再把响应（含 SSE）翻回 Anthropic 形态。
    """
    denied = _anthropic_auth(request)
    if denied is not None:
        return _cors(denied)
    off = _anthropic_disabled(request)
    if off is not None:
        return _cors(off)
    try:
        abody = await request.json()
    except Exception:
        return _cors(JSONResponse(status_code=400,
                                  content=ac.error_body(400, "Invalid JSON")))
    if not isinstance(abody, dict):
        return _cors(JSONResponse(status_code=400,
                                  content=ac.error_body(400, "Body must be a JSON object")))
    pool = request.app.state.pool
    conf = _anthropic_conf(request)
    model = _pick_model(abody.get("model"), conf, pool)
    try:
        oa_body = ac.to_openai_request(abody, model=model)
    except ValueError as exc:
        return _cors(JSONResponse(status_code=400,
                                  content=ac.error_body(400, str(exc), "invalid_request_error")))
    input_tokens = ac.estimate_input_tokens(abody)
    # 响应里的 model 字段按 Anthropic 习惯回显请求原名（真实落点看
    # X-Bridge-Resolved-Model 响应头）；翻译成 OpenAI 时用的是解析后的 model。
    resp_model = str(abody.get("model") or model or oa_body.get("model") or "")
    resp = await _serve_chat(request, oa_body)
    wrapped = await _anthropic_wrap(resp, model=resp_model,
                                    input_tokens=input_tokens)
    return _cors(wrapped)


@router.post("/v1/messages/count_tokens")
async def anthropic_count_tokens(request: Request):
    """Claude Code 统计上下文 token 数用（本地粗估，不调上游、不花钱）。"""
    denied = _anthropic_auth(request)
    if denied is not None:
        return _cors(denied)
    off = _anthropic_disabled(request)
    if off is not None:
        return _cors(off)
    try:
        abody = await request.json()
    except Exception:
        return _cors(JSONResponse(status_code=400,
                                  content=ac.error_body(400, "Invalid JSON")))
    if not isinstance(abody, dict):
        abody = {}
    return _cors(JSONResponse(content={"input_tokens": ac.estimate_input_tokens(abody)}))


@router.get("/")
def root(request: Request):
    pool = request.app.state.pool
    return {
        "service": "LLM API Pool",
        "endpoints": ["/v1/chat/completions", "/v1/messages", "/v1/models",
                      "/v1/status", "/healthz", "/admin"],
        "models": [m["id"] for m in aggregate_models(pool)],
        "hint": "Base URL 填 http://<host>:<port>/v1（Claude Code 用 /v1/messages）",
    }
