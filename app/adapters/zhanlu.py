# -*- coding: utf-8 -*-
"""zhanlu：湛卢直连通道（标准 OpenAI 兼容，绕过本地 agent 中间层）。

与 zhanlu 通道的区别：
  - zhanlu（直连）：用本机登录凭据自签 DPoP，直连 aigateway 的 /v1/chat/completions，
    上游就是标准 OpenAI 流，没有后台 agent 任务，SSE 原样透传即可。

安全/运维约定（见 DEVNOTES）：
  - 只作为主用通道；启用它时必须停用官方客户端，避免争用会轮换的
    refreshToken（轮换只写本模块缓存，不回写官方 auth 文件）。
  - 账号走的是用户自己的额度；绕过官方客户端可能违反服务条款，有封号风险。
"""
import json
import logging
import threading
import time

from base import (
    Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED,
    upstream_error_message as _error_message,
)
from zhanlu_auth import ZhanluDirectAuth, DirectAuthError

log = logging.getLogger("pool.zhanlu")

DEFAULT_MODELS = {
    "deepseek-v4.1-flash": "moma/deepseek-v4.1-flash",
    "deepseek-latest-flash": "moma/deepseek-latest-flash",
    "glm-5.3": "moma/glm-5.3",
    "glm-5.3-flash": "moma/glm-5.3-flash",
    "qwen3.6-35b-a3b": "moma/qwen3.6-35b-a3b",
}

# 官方元数据不可用时的兜底窗口（仅列表展示用；实测/官方元数据会覆盖它）
_CONTEXT_DEFAULT = 1048576
_META_TIMEOUT = 20.0


# 旧调用点兼容：解析实现已抽到 base.upstream_error_message；保留模块级别名。
class ZhanluAdapter(Adapter):
    kind = "zhanlu"

    def __init__(self, cid, name, priority=9, timeout=120.0,
                 model_table=None, gateway=None, base_dir=None,
                 computer_id=None, opener=None, http_post=None, http_get=None,
                 **extra):
        super(ZhanluAdapter, self).__init__(
            cid, name, priority, timeout, **extra)
        self.model_table = dict(model_table or DEFAULT_MODELS)
        self.gateway = (gateway or "https://ecloud.10086.cn/api/query/aigateway").rstrip("/")
        self._http_post = http_post  # 可注入：测试用假响应，不触网
        self._http_get = http_get    # 可注入：元数据 GET，测试用假响应
        self._auth = ZhanluDirectAuth(
            base_dir=base_dir, computer_id=computer_id, gateway=self.gateway,
            opener=opener, writeback=True,
            ca_bundle=extra.get("ca_bundle"))
        self._models_cache = None
        self._models_ts = 0.0
        self._models_lock = threading.Lock()
        # 官方模型元数据（/gateway/v1/model/info 的 limit.context /
        # modalities.input）；一次拉取后进程内缓存，失败不阻断主流程。
        self._meta_lock = threading.Lock()
        self._meta = None
        self._meta_ts = 0.0
        # 元数据刷新单独一把锁：网络 I/O 绝不持 _meta_lock，避免 /healthz
        # 调 list_models() 时被 20s 的同步 HTTP 卡住（托盘判「已停止」自愈重启）。
        self._meta_refresh_lock = threading.Lock()
        self._meta_refreshing = False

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
            ca_bundle=ch.get("ca_bundle") or None,
        )

    # ---------------------------------------------------------------- 模型

    def discovered_models(self, fetch=True, async_refresh=False):
        """官方元数据里的模型 {短名: modelID}（含配置表之外的新模型）。

        网关 /gateway/v1/model/info 新上线模型（如 moma/kimi-k3.1-pro）时，
        不改代码也能在这里发现。排除智能路由 moma/auto（无独立模型名）。
        fetch=False 只读已缓存元数据（不触网）；元数据不可用时返回 {}。
        """
        meta = (self.provider_meta(async_refresh=async_refresh)
                if fetch else self._meta) or {}
        out = {}
        for mid in meta:
            if not isinstance(mid, str) or not mid.strip():
                continue
            key = mid.strip()
            # 只认 moma/ 命名空间：网关元数据可能混有其它供应商/内部前缀，
            # 不是本通道 zhanlu provider 能直连的模型。
            if not key.startswith("moma/"):
                continue
            short = key.split("/", 1)[1]
            if not short or short == "auto":
                continue
            out[short] = key
        return out

    def full_model_table(self, fetch=True, async_refresh=False):
        """配置 model_table ∪ 官方元数据发现的新模型（配置表优先，顺序稳定）。"""
        out = dict(self.model_table)
        for short, mid in (self.discovered_models(
                fetch=fetch, async_refresh=async_refresh) or {}).items():
            out.setdefault(short, mid)
        return out

    def _resolve(self, client_model):
        key = (client_model or "").strip()
        # 静态表内的模型零成本直接命中，不为它们多拉一次元数据。
        if key in self.model_table:
            return key, self.model_table[key]
        for short, mid in self.model_table.items():
            if mid == key or mid.endswith("/" + key):
                return short, mid
        table = self.full_model_table(fetch=True, async_refresh=True)
        if key in table:
            return key, table[key]
        for short, mid in table.items():
            if mid == key or mid.endswith("/" + key):
                return short, mid
        return None, None

    def supports_model(self, model):
        short, _ = self._resolve(model)
        return short is not None

    def _fetch_meta(self):
        """拉取并写缓存。只持 _meta_refresh_lock，不持 _meta_lock 做网络 I/O。"""
        out = {}
        try:
            url = self._auth.model_gateway() + "/gateway/v1/model/info"
            headers = self._auth.auth_headers("GET", url)
            status, data = self._get_json(url, headers)
            if status == 200 and isinstance(data, dict):
                for row in (data.get("data") or []):
                    if not isinstance(row, dict):
                        continue
                    mid = row.get("model_name")
                    info = row.get("model_info") or {}
                    if not mid or not isinstance(info, dict):
                        continue
                    limit = info.get("limit") or {}
                    mod = info.get("modalities") or {}
                    inp = mod.get("input") or []
                    if isinstance(inp, dict):
                        inp_set = {str(k).lower() for k, v in inp.items() if v}
                    elif isinstance(inp, (list, tuple)):
                        inp_set = {str(x).lower() for x in inp}
                    else:
                        inp_set = set()
                    out[mid] = {
                        "context": int(limit.get("context") or 0) or None,
                        "output": int(limit.get("output") or 0) or None,
                        "input": {k: (k in inp_set) for k in (
                            "text", "image", "audio", "video", "pdf")},
                    }
                log.info("直连 /gateway/v1/model/info meta: %d models", len(out))
            else:
                log.warning("直连 model/info meta: HTTP %s", status)
        except Exception as exc:  # noqa: BLE001 - 元数据不可用不能挡住主流程
            log.warning("直连 model/info meta failed: %r", exc)
        with self._meta_lock:
            self._meta, self._meta_ts = out, time.time()
        return out

    def _refresh_meta_bg(self):
        try:
            self._fetch_meta()
        finally:
            with self._meta_refresh_lock:
                self._meta_refreshing = False

    def provider_meta(self, max_age=3600.0, async_refresh=False):
        """从直连网关 GET /gateway/v1/model/info 读官方模型元数据，按 modelID 索引。

        该端点给出每个模型的 limit.{context,output} 与 modalities.input，
        供上下文实测、模型列表、能力探测共用（zl.exe 客户端自己也是读它）。
        失败返回 {}，绝不阻断正常请求；空结果只缓存 60s 便于自愈。

        async_refresh=True（/healthz→list_models、请求主链→supports_model 用）：
        缓存过期时立即返回旧缓存/{}，另起守护线程刷新，绝不阻塞调用方。
        """
        with self._meta_lock:
            now = time.time()
            fresh = self._meta is not None and now - self._meta_ts < (
                max_age if self._meta else 60.0)
            cached = self._meta
        if fresh:
            return cached
        if async_refresh:
            with self._meta_refresh_lock:
                if not self._meta_refreshing:
                    self._meta_refreshing = True
                    threading.Thread(target=self._refresh_meta_bg,
                                     daemon=True).start()
            return cached or {}
        with self._meta_refresh_lock:
            with self._meta_lock:
                now = time.time()
                if self._meta is not None and now - self._meta_ts < (
                        max_age if self._meta else 60.0):
                    return self._meta
            return self._fetch_meta()

    def meta_for(self, client_model):
        """按对外模型名取该模型的官方元数据；不可用时返回 None。"""
        short, mid = self._resolve(client_model)
        if not mid:
            return None
        return (self.provider_meta() or {}).get(mid)

    def _get_json(self, url, headers):
        """发 GET 并解析 JSON；返回 (status, obj)。HTTP 错误保留状态码，不抛。"""
        if self._http_get is not None:
            resp = self._http_get(url, headers, _META_TIMEOUT)
            st = getattr(resp, "status_code", None)
            if st is None:
                st = getattr(resp, "status", 200)
            raw = resp.read()
            try:
                resp.close()
            except Exception:
                pass
            return st, (json.loads(raw.decode("utf-8", "replace")) if st == 200 else {})
        import urllib.request
        import urllib.error
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(
                    req, timeout=_META_TIMEOUT,
                    context=self._auth.http_context()) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as he:
            return he.code, {}

    def list_models(self):
        now = 1795659844
        meta = self.provider_meta(async_refresh=True)
        table = self.full_model_table(fetch=True, async_refresh=True)
        return [
            {"id": short, "object": "model", "created": now,
             "owned_by": "zhanlu",
             "description": "Zhanlu 直连（" + mid + "）",
             "context_length": (meta.get(mid) or {}).get("context") or _CONTEXT_DEFAULT}
            for short, mid in table.items()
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
            resp = urllib.request.urlopen(
                req, timeout=self.timeout, context=self._auth.http_context())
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
                % (client_model, ", ".join(self.full_model_table(fetch=False))),
                status=400)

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
            msg = _error_message(err)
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
        raw = resp.read().decode("utf-8", "replace")
        try:
            resp.close()
        except Exception:
            pass
        try:
            data = json.loads(raw) if raw.strip() else None
        except ValueError:
            data = None
        if not isinstance(data, dict):
            # 上游对不支持的请求内容（非法 image_url 的对照组、input_audio 等）会以
            # HTTP 200 + 响应体 null 拒绝，而不是 4xx。必须按「明确拒绝」抛出：
            # 不能把 None.get 的 AttributeError 漏给路由（会被当上游故障记熔断），
            # 能力探测也靠 UPSTREAM_REJECTED 判定该模态不被接受。
            raise UpstreamError(
                UPSTREAM_REJECTED,
                "直连上游拒绝了该请求（HTTP 200 但响应体为空/null），"
                "该模型可能不支持所传内容或参数格式",
            )
        usage = data.get("usage") or {}
        return data, out_model, {
            "prompt_tokens": usage.get("prompt_tokens"),
            "completion_tokens": usage.get("completion_tokens"),
        }
