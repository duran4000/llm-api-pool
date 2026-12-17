"""
MobileWork 本地模型代理适配器
============================
把 MobileWork 自带的本地模型代理（127.0.0.1:<动态端口>、路径 /p/<name>/chat/completions）
包装成池内通道。移植自 mobilework-model-bridge/bridge.py 的成熟逻辑：
  - 动态端口文件读取（每次请求重读，吸收端口漂移）
  - 模型名映射（客户端名 -> 上游路径 + 上游真实模型名）
  - clamp_output_tokens：按 context 比例压 max_tokens（context/6，下限 2048）
  - preflight 自适应重试：解析上游 preflight 拒绝信息，重算 max_tokens 重试一次
依赖：仅 Python 标准库。
"""
import json
import os
import re
import secrets
import socket
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from base import (Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED,
                  upstream_error_text)

# 官方平台「消耗明细」的请求ID就是网关的 x-msg-id：MobileWork 引擎插件写这个头，
# 本地模型代理原样转发给网关，网关按它聚合 token。经中转调用时此前没带这个头，
# 明细里那一列就是空的。这里按引擎同格式合成，让两边能对账。
# 格式：msg_<6字节时间戳+计数器 hex><14 位 base62 随机串>。
_BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_MSG_ID_LOCK = threading.Lock()
_MSG_ID_TS = 0
_MSG_ID_COUNTER = 0


def new_msg_id():
    """生成与 MobileWork 引擎同格式的轮次 ID（msg_ 前缀 + 12hex + 14base62）。"""
    global _MSG_ID_TS, _MSG_ID_COUNTER
    now = int(time.time() * 1000)
    with _MSG_ID_LOCK:
        if now != _MSG_ID_TS:
            _MSG_ID_TS, _MSG_ID_COUNTER = now, 0
        _MSG_ID_COUNTER += 1
        counter = _MSG_ID_COUNTER
    encoded = (now << 12) | (counter & 0xFFF)
    hexpart = "".join("%02x" % ((encoded >> (40 - i * 8)) & 0xFF) for i in range(6))
    rand = "".join(secrets.choice(_BASE62) for _ in range(14))
    return "msg_%s%s" % (hexpart, rand)

# 上游 preflight 拒绝信息解析：
# "estimated 147378 prompt tokens exceeds the model's maximum safe input of
#  96608 tokens (context 196608, max_tokens 98000)"
PREFLIGHT_RE = re.compile(
    r"estimated\s+(\d+)\s+prompt tokens.*?maximum safe input of\s+(\d+)\s+tokens"
    r".*?context\s+(\d+).*?max_tokens\s+(\d+)",
    re.IGNORECASE | re.DOTALL,
)


class MobileWorkAdapter(Adapter):
    kind = "mobilework"

    def __init__(self, cid, name, priority, port_file, model_table=None,
                 timeout=600.0, upstream_api_key="proxy"):
        super().__init__(cid, name, priority, timeout=timeout)
        self.port_file = os.path.expandvars(os.path.expanduser(port_file))
        self.model_table = model_table or {}   # 客户端模型名 -> 元信息
        self.upstream_api_key = upstream_api_key
        self._session_lock = threading.Lock()

    @classmethod
    def from_config(cls, cid, ch):
        mt = ch.get("models") or {}
        defaults = {
            "auto": {"upstream_path": "mw-auto", "upstream_model": "auto",
                     "desc": "智能推荐（上游 deepseek-v4-flash）", "context": 196608},
            "coding": {"upstream_path": "moma-coding-auto",
                       "upstream_model": "moma/coding-auto",
                       "desc": "MOMA 编码专用（上游 dsv4_910C）", "context": 196608},
            "dsv4.1-flash": {"upstream_path": "moma-dsv4-1-flash",
                             "upstream_model": "dsv4.1-flash",
                             "desc": "MOMA 默认模型，支持读图，超长上下文",
                             "context": 389120},
        }
        for k, v in defaults.items():
            mt.setdefault(k, v)
        return cls(
            cid=cid,
            name=ch.get("name") or "MobileWork 本地代理",
            priority=ch.get("priority", 10),
            port_file=ch.get("port_file", "~/.mobilework/model-proxy-port"),
            model_table=mt,
            timeout=float(ch.get("timeout", 600)),
            upstream_api_key=ch.get("upstream_api_key", "proxy"),
        )

    # ---------------------------------------------------------------- 端口

    def _read_proxy_port(self):
        try:
            with open(self.port_file, "r", encoding="utf-8") as f:
                raw = f.read().strip()
        except OSError as exc:
            raise UpstreamError(
                UPSTREAM_UNAVAILABLE,
                "无法读取端口文件 %s：%s（请确认 MobileWork 正在运行）"
                % (self.port_file, exc))
        digits = ""
        for ch in raw:
            if ch.isdigit():
                digits += ch
            elif digits:
                break
        if not digits:
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "端口文件中未找到有效端口号 %r" % raw)
        port = int(digits)
        if not (1 <= port <= 65535):
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "端口号超出范围 1-65535：%d" % port)
        return port

    def _proxy_base(self):
        return "http://127.0.0.1:%d" % self._read_proxy_port()

    # ---------------------------------------------------------------- 模型

    def _resolve(self, client_model):
        key = (client_model or "").strip()
        if not key:
            key = "dsv4.1-flash"
        entry = self.model_table.get(key)
        if entry is None:
            for name, info in self.model_table.items():
                if info.get("upstream_model") == key or info.get("upstream_path") == key:
                    key, entry = name, info
                    break
        if entry is None:
            return None
        url = "%s/p/%s/chat/completions" % (self._proxy_base(), entry["upstream_path"])
        return url, entry["upstream_model"], key, entry.get("context", 0)

    def supports_model(self, model):
        key = (model or "").strip()
        if not key:
            return True
        if key in self.model_table:
            return True
        for info in self.model_table.values():
            if info.get("upstream_model") == key or info.get("upstream_path") == key:
                return True
        return False

    def list_models(self):
        now = 1795659844
        return [
            {"id": name, "object": "model", "created": now,
             "owned_by": "mobilework", "description": info.get("desc", ""),
             "context_length": info.get("context", 0)}
            for name, info in self.model_table.items()
        ]

    # ---------------------------------------------------------------- 健康

    def health(self):
        try:
            port = self._read_proxy_port()
        except UpstreamError as e:
            return {"ok": False, "detail": e.message}
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2.0)
        try:
            s.connect(("127.0.0.1", port))
            return {"ok": True, "detail": "上游端口 %d 可达" % port}
        except OSError as exc:
            return {"ok": False, "detail": "端口 %d 不可达：%s" % (port, exc)}
        finally:
            s.close()

    # ---------------------------------------------------------------- 请求体改写

    def _clamp_output_tokens(self, payload, ctx):
        if not ctx:
            return
        cap = max(2048, ctx // 6)
        for tk in ("max_tokens", "max_completion_tokens"):
            v = payload.get(tk)
            if isinstance(v, int) and v > cap:
                payload[tk] = cap

    def _apply_preflight_adjustment(self, payload, detail, ctx):
        m = PREFLIGHT_RE.search(detail)
        if not m:
            return False
        try:
            estimated, safe, error_ctx, error_max = (int(x) for x in m.groups())
        except (TypeError, ValueError):
            return False
        reserve = max(0, error_ctx - safe - error_max)
        new_max = error_ctx - estimated - reserve - 2048
        current = payload.get("max_tokens", payload.get("max_completion_tokens", 0))
        if not isinstance(current, int) or not (1024 <= new_max < current):
            return False
        changed = False
        for tk in ("max_tokens", "max_completion_tokens"):
            if tk in payload:
                payload[tk] = new_max
                changed = True
        if not changed:
            payload["max_tokens"] = new_max
        return True

    # ---------------------------------------------------------------- 转发放置

    def _forward(self, url, payload, stream, msg_id=""):
        """返回 (status, headers, resp_or_body)。stream=True 时返回响应对象供迭代。

        msg_id 作为 x-msg-id 交给本地代理，代理透传给官方网关；官方消耗明细
        据此显示请求ID。preflight 重试必须复用同一个 ID，避免一次请求在明细里
        出现两条不同请求ID。
        """
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Authorization": "Bearer %s" % self.upstream_api_key,
            "Accept": "text/event-stream" if stream else "application/json",
        }
        if msg_id:
            headers["x-msg-id"] = msg_id
        req = urllib.request.Request(url, data=body, method="POST", headers=headers)
        resp = urllib.request.urlopen(req, timeout=self.timeout)
        headers = {k.lower(): v for k, v in resp.headers.items()}
        if stream:
            return resp.status, headers, resp
        try:
            return resp.status, headers, resp.read()
        finally:
            resp.close()

    def chat(self, body: dict, stream: bool):
        client_model = (body.get("model") or "").strip()
        resolved = self._resolve(client_model)
        if resolved is None:
            raise UpstreamError(
                UPSTREAM_REJECTED, "未知模型 %r；可用模型：%s"
                % (client_model, ", ".join(self.model_table)),
                status=400)
        url, upstream_model, canonical, ctx = resolved
        payload = dict(body)
        payload["model"] = upstream_model
        self._clamp_output_tokens(payload, ctx)
        # 一次客户端请求 = 一个官方轮次ID；preflight 重试沿用同一个，
        # 明细里不会因重试出现两条不同请求ID。
        msg_id = new_msg_id()

        # 第一层 preflight 自适应（重试一次）
        try:
            status, headers, result = self._forward(url, payload, stream, msg_id)
            retried = False
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")
            except Exception:
                pass
            if (exc.code == 400 and ctx
                    and self._apply_preflight_adjustment(payload, detail, ctx)):
                retried = True
                try:
                    status, headers, result = self._forward(url, payload, stream, msg_id)
                except urllib.error.HTTPError as exc2:
                    raise UpstreamError(
                        UPSTREAM_UNAVAILABLE,
                        "上游 MobileWork 返回 HTTP %s（重试后）：%s"
                        % (exc2.code, upstream_error_text(detail, 400)),
                        status=exc2.code)
            else:
                raise UpstreamError(
                    UPSTREAM_UNAVAILABLE,
                    "上游 MobileWork 返回 HTTP %s：%s"
                    % (exc.code, upstream_error_text(detail, 400)),
                    status=exc.code)
        except urllib.error.URLError as exc:
            raise UpstreamError(
                UPSTREAM_UNAVAILABLE,
                "无法连接 MobileWork 本地代理（%s）。请确认 MobileWork 正在运行。"
                % exc.reason)
        except (TimeoutError, socket.timeout) as exc:
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "连接 MobileWork 上游超时：%r" % exc)

        if not (200 <= status < 300):
            detail = result.decode("utf-8", "replace") if not stream else ""
            raise UpstreamError(
                UPSTREAM_UNAVAILABLE, "上游 MobileWork 返回 HTTP %s：%s"
                % (status, upstream_error_text(detail, 500)), status=status)

        if stream:
            def gen():
                try:
                    while True:
                        chunk = result.read(4096)
                        if not chunk:
                            break
                        yield chunk
                finally:
                    result.close()

            return gen(), upstream_model, {"prompt_tokens": 0, "completion_tokens": 0,
                                           "_msg_id": msg_id}
        else:
            try:
                data = json.loads(result.decode("utf-8", "replace"))
            except ValueError:
                raise UpstreamError(
                    UPSTREAM_UNAVAILABLE, "上游 MobileWork 返回非 JSON：%s"
                    % result[:200].decode("utf-8", "replace"))
            usage = data.get("usage") or {}
            return data, upstream_model, {
                "prompt_tokens": usage.get("prompt_tokens"),
                "completion_tokens": usage.get("completion_tokens"),
                "_msg_id": msg_id,
            }
