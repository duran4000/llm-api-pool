"""
官方 DeepSeek API 适配器
=======================
标准 OpenAI 兼容端点（https://api.deepseek.com/v1），原生支持 function calling。
请求体基本原样转发，仅修正 base_url、鉴权、超时。
使用 requests（curl_cffi 的 requests 兼容层），透传 SSE 流。
"""
import json
import threading
import time
from pathlib import Path

import requests  # curl_cffi.requests（兼容 requests API，支持 impersonate）

from base import Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED

# 全局开关：是否在转发前补齐历史里缺失的 reasoning_content。
# 诊断期默认关闭（让故障可复现、供 rc_trace 配对取证）；由 app.py 按 config
# 的 reasoning_repair.enabled 设置。测试可直接改这个模块级变量。
REASONING_REPAIR_ENABLED = False

# 补齐观测日志：每次真实补齐追加一行，只记时间/条数/落点，绝不记正文或 token。
# 与 routes 的 reasoning_diag.jsonl（只在报错时写）互补——后者无法证明「补齐发生过」。
# 注意：本文件在 app/adapters/ 下，需回退三层才到项目根（与 routes.py 的 parent.parent 不同）。
REPAIR_LOG_PATH = Path(__file__).resolve().parent.parent.parent / "logs" / "reasoning_repair.jsonl"


def _log_repair(model, n_repaired, n_messages):
    """记录一次补齐事件；写入失败绝不影响转发。"""
    try:
        p = Path(REPAIR_LOG_PATH)
        p.parent.mkdir(parents=True, exist_ok=True)
        rec = {
            "time": time.strftime("%H:%M:%S"),
            "model": str(model or "")[:120],
            "n_repaired": n_repaired,
            "n_messages": n_messages,
        }
        with p.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass


def ensure_reasoning_content(messages, force=False):
    """DeepSeek thinking 模式的 reasoning_content 回传补齐。

    DeepSeek 在 thinking 模式下要求历史 assistant 消息回传 `reasoning_content`，
    否则 400: "reasoning_content in the thinking mode must be passed back"。
    实测给所有缺失的 assistant 补 `reasoning_content: ""` 后 200，空串与
    「没有思考过程」等价，不改变语义；非 thinking 会话补空串同样被上游接受。

    force=False（旧判据，仅测试/兼容用）：仅当历史里还残留至少一条非空 rc 才补。
      2026-12-03 23:16 实测暴露漏洞——客户端把 rc **全清光**时该判据不成立，
      明明该补却漏掉，导致 400。
    force=True（DeepSeek 通道实际使用）：只要有 assistant 缺 rc 就补，不依赖
      历史里是否还残留 rc。实测 155 条全无 rc 的历史补空串后 400→200。

    返回是否补过（供测试 / 观测）。调用方需自行深拷贝 messages，避免污染原始 body。
    """
    if not isinstance(messages, list):
        return False
    if not force:
        seen = any(
            isinstance(m, dict) and m.get("role") == "assistant"
            and isinstance(m.get("reasoning_content"), str) and m["reasoning_content"]
            for m in messages
        )
        if not seen:
            return False
    changed = False
    for m in messages:
        if (isinstance(m, dict) and m.get("role") == "assistant"
                and m.get("reasoning_content") is None):  # 缺键或显式 null；空串视为已就位
            m["reasoning_content"] = ""
            changed = True
    return changed


class OfficialAdapter(Adapter):
    kind = "official"

    def __init__(self, cid, name, priority, api_key, base_url="https://api.deepseek.com/v1",
                 timeout=120.0, extra_headers=None, models=None):
        super().__init__(cid, name, priority, timeout=timeout)
        self.api_key = api_key
        self.base_url = (base_url or "https://api.deepseek.com/v1").rstrip("/")
        self.extra_headers = extra_headers or {}
        self.chat_url = "%s/chat/completions" % self.base_url
        # 通道自己的模型清单（可选）。为空时不限制——official 只是 OpenAI 兼容
        # 通用端点，实际支持哪些模型由上游决定；对外白名单由资源池统一把关。
        self.models = list(models or [])
        # 按线程复用 HTTP 连接：路由层用 run_in_threadpool 并发调用，每个工作线程
        # 各自持一个 Session，避免每次请求重做 TCP+TLS 握手（实测每次 0.17~0.7s）。
        self._tls = threading.local()

    def _session(self):
        s = getattr(self._tls, "session", None)
        if s is None:
            s = requests.Session()
            self._tls.session = s
        return s

    @classmethod
    def from_config(cls, cid, ch):
        return cls(
            cid=cid,
            name=ch.get("name") or "官方 DeepSeek API",
            priority=ch.get("priority", 5),
            api_key=ch.get("api_key", ""),
            base_url=ch.get("base_url", "https://api.deepseek.com/v1"),
            timeout=float(ch.get("timeout", 120)),
            extra_headers=ch.get("headers") or {},
            models=ch.get("models") or [],
        )

    def _available(self):
        return bool(self.api_key) and not self.api_key.startswith("sk-REPLACE")

    def _headers(self):
        return {
            "Authorization": "Bearer %s" % self.api_key,
            "Content-Type": "application/json",
            **self.extra_headers,
        }

    def health(self):
        if not self._available():
            return {"ok": False, "detail": "未配置 api_key（或为占位符）"}
        # 轻量竞价：只做 TCP+TLS 层，不真正打 chat 接口
        try:
            import socket
            from urllib.parse import urlparse
            u = urlparse(self.base_url)
            host, port = u.hostname, u.port or (443 if u.scheme == "https" else 80)
            s = socket.create_connection((host, port), timeout=3)
            s.close()
            return {"ok": True, "detail": "%s 可达" % host}
        except OSError as exc:
            return {"ok": False, "detail": "无法连接 %s：%s" % (self.base_url, exc)}

    def supports_model(self, model):
        key = (model or "").strip()
        if not key:
            return True
        # 配置里显式列了模型才按清单过滤；没列就放行，由资源池白名单决定
        # 对外可用性。之前硬编码只认 deepseek-*，导致 MiniMax 等官方兼容端点
        # 被误判为「通道不支持模型」。
        if self.models:
            return key in self.models
        return True

    def list_models(self):
        now = 1677610602
        return [
            {"id": "deepseek-chat", "object": "model", "created": now,
             "owned_by": "deepseek", "context_length": 1048576},
            {"id": "deepseek-reasoner", "object": "model", "created": now,
             "owned_by": "deepseek", "context_length": 1048576},
        ]

    def chat(self, body: dict, stream: bool):
        if not self._available():
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "官方 API 未配置 api_key 或为占位符")
        payload = dict(body)
        payload["stream"] = stream
        if "pool_channel" in payload:
            payload.pop("pool_channel")
        # 深拷贝 messages 再补 rc，避免污染路由层的原始 body（切通道重试会复用）。
        # 受 REASONING_REPAIR_ENABLED 控制：诊断期关闭，让故障可复现、供时序取证。
        msgs = payload.get("messages")
        if REASONING_REPAIR_ENABLED and isinstance(msgs, list):
            # DeepSeek 通道强制补（不依赖历史残留 rc——客户端可能全清光）；
            # 其他 official 兼容通道维持旧判据，避免误伤非 thinking 会话。
            force = "deepseek" in str(self.cid).lower()
            n_repaired = sum(1 for m in msgs if isinstance(m, dict)
                             and m.get("role") == "assistant"
                             and m.get("reasoning_content") is None)
            payload["messages"] = [dict(m) if isinstance(m, dict) else m for m in msgs]
            if ensure_reasoning_content(payload["messages"], force=force):
                _log_repair(payload.get("model"), n_repaired, len(msgs))
        try:
            resp = self._session().post(
                self.chat_url, headers=self._headers(), json=payload,
                timeout=self.timeout, stream=stream,
            )
        except requests.RequestException as exc:
            raise UpstreamError(
                UPSTREAM_UNAVAILABLE, "官方 API 请求失败：%r" % exc)

        model = body.get("model", "")
        if resp.status_code != 200:
            try:
                err = resp.json()
            except Exception:
                err = {"message": resp.text[:500]}
            kind = UPSTREAM_UNAVAILABLE if resp.status_code >= 500 \
                or resp.status_code in (401, 403, 429) else UPSTREAM_REJECTED
            raise UpstreamError(
                kind, err.get("error", {}).get("message") or str(err),
                status=resp.status_code, payload=err)

        if stream:
            def gen():
                try:
                    for chunk in resp.iter_content(chunk_size=None):
                        if chunk:
                            yield chunk
                finally:
                    resp.close()

            return gen(), model, {}
        else:
            data = resp.json()
            resp.close()
            usage = data.get("usage") or {}
            return (data, model, {
                "prompt_tokens": usage.get("prompt_tokens"),
                "completion_tokens": usage.get("completion_tokens"),
            })
