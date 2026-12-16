# -*- coding: utf-8 -*-
"""zhanlu1：湛卢直连通道（标准 OpenAI 兼容，绕过本地 agent 中间层）。

与 zhanlu 通道的区别：
  - zhanlu：走 `zl.exe serve` 的 Kilo 协议（session/message/parts），带 agent 工具循环，
    需要静默保活、重放去重、abort、进度文本处理；
  - zhanlu1：用本机登录凭据自签 DPoP，直连 aigateway 的 /v1/chat/completions，
    上游就是标准 OpenAI 流，没有后台 agent 任务，SSE 原样透传即可。

安全/运维约定（见 DEVNOTES 与 HANDOFF.md）：
  - 只作为主用通道；启用它时必须停用 zhanlu / 官方客户端，避免争用会轮换的
    refreshToken（轮换只写本模块缓存，不回写官方 auth 文件）。
  - 账号走的是用户自己的额度；绕过官方客户端可能违反服务条款，有封号风险。
"""
import json
import threading
import time

from base import (
    Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED,
)
from zl_direct_auth import ZlDirectAuth, DirectAuthError

DEFAULT_MODELS = {
    "deepseek-v4.1-flash": "moma/deepseek-v4.1-flash",
    "deepseek-latest-flash": "moma/deepseek-latest-flash",
    "glm-5.3": "moma/glm-5.3",
    "glm-5.3-flash": "moma/glm-5.3-flash",
    "qwen3.6-35b-a3b": "moma/qwen3.6-35b-a3b",
}


class Zhanlu1Adapter(Adapter):
    kind = "zhanlu1"

    def __init__(self, cid, name, priority=9, timeout=120.0,
                 model_table=None, gateway=None, base_dir=None,
                 computer_id=None, opener=None, http_post=None, **extra):
        super(Zhanlu1Adapter, self).__init__(
            cid, name, priority, timeout, **extra)
        self.model_table = dict(model_table or DEFAULT_MODELS)
        self.gateway = (gateway or "https://ecloud.10086.cn/api/query/aigateway").rstrip("/")
        self._http_post = http_post  # 可注入：测试用假响应，不触网
        self._auth = ZlDirectAuth(
            base_dir=base_dir, computer_id=computer_id, gateway=self.gateway,
            opener=opener)
        self._models_cache = None
        self._models_ts = 0.0
        self._models_lock = threading.Lock()

    @classmethod
    def from_config(cls, cid, ch):
        mt = dict(DEFAULT_MODELS)
        for k, v in (ch.get("models") or {}).items():
            mt[k] = v if isinstance(v, str) else v.get("model_id") or k
        return cls(
            cid=cid,
            name=ch.get("name") or "Zhanlu 直连",
            priority=ch.get("priority", 9),
            timeout=float(ch.get("timeout", 120)),
            model_table=mt,
            gateway=ch.get("gateway") or None,
        )

    # ---------------------------------------------------------------- 模型

    def _resolve(self, client_model):
        key = (client_model or "").strip()
        if key in self.model_table:
            return key, self.model_table[key]
        for short, mid in self.model_table.items():
            if mid == key or mid.endswith("/" + key):
                return short, mid
        return None, None

    def supports_model(self, model):
        short, _ = self._resolve(model)
        return short is not None

    def list_models(self):
        now = 1795659844
        return [
            {"id": short, "object": "model", "created": now,
             "owned_by": "zhanlu1", "description": "Zhanlu 直连（" + mid + "）",
             "context_length": 1048576}
            for short, mid in self.model_table.items()
        ]

    def health(self):
        try:
            base = self._auth.model_gateway()
            return {"ok": True, "detail": "直连网关 %s 已配置" % base}
        except DirectAuthError as e:
            return {"ok": False, "detail": str(e)}
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "detail": type(e).__name__}

    # ---------------------------------------------------------------- 请求

    def _post(self, path, payload, stream=False):
        """返回 (status, resp)；HTTPError 也算一次正常应答，保留状态码交给 chat 分类。"""
        url = self._auth.model_gateway() + path
        headers = self._auth.auth_headers("POST", url)
        headers["Content-Type"] = "application/json"
        if self._http_post is not None:
            resp = self._http_post(url, headers, payload, stream, self.timeout)
            st = getattr(resp, "status_code", None)
            if st is None:
                st = getattr(resp, "status", 200)
            return st, resp
        import urllib.request
        import urllib.error
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            resp = urllib.request.urlopen(req, timeout=self.timeout)
            return resp.status, resp
        except urllib.error.HTTPError as he:
            # 4xx/5xx 是上游的明确答复（如模型未开通 400、风控 429），要按状态码
            # 分类，不能笼统当连接失败；body 也读出来供错误提示。
            return he.code, he
        except Exception as exc:
            # 不把 headers（含 token/proof）拼进错误信息
            raise UpstreamError(
                UPSTREAM_UNAVAILABLE, "湛卢直连请求失败：%s" % type(exc).__name__)

    def chat(self, body: dict, stream: bool):
        client_model = (body.get("model") or "").strip()
        short, model_id = self._resolve(client_model)
        if not model_id:
            raise UpstreamError(
                UPSTREAM_REJECTED,
                "未知模型 %r；可用模型：%s"
                % (client_model, ", ".join(self.model_table)), status=400)

        payload = dict(body)
        payload["model"] = model_id   # 对外短名 → 上游 modelID
        payload["stream"] = bool(stream)
        payload.pop("pool_channel", None)

        status, resp = self._post("/v1/chat/completions", payload, stream=stream)
        if status != 200:
            try:
                raw = resp.read().decode("utf-8", "replace")
                err = json.loads(raw)
            except Exception:
                err = {}
            msg = (err.get("error") or {}).get("message") or str(err)[:200]
            kind = UPSTREAM_UNAVAILABLE if status in (401, 403, 429) or status >= 500 \
                else UPSTREAM_REJECTED
            raise UpstreamError(kind, msg, status=status, payload=err)

        out_model = client_model or short
        if stream:
            def gen():
                try:
                    while True:
                        chunk = resp.read(4096)
                        if not chunk:
                            break
                        yield chunk
                finally:
                    try:
                        resp.close()
                    except Exception:
                        pass

            return gen(), out_model, {}
        data = json.loads(resp.read().decode("utf-8", "replace"))
        try:
            resp.close()
        except Exception:
            pass
        usage = data.get("usage") or {}
        return data, out_model, {
            "prompt_tokens": usage.get("prompt_tokens"),
            "completion_tokens": usage.get("completion_tokens"),
        }
