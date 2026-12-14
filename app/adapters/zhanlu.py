"""
Zhanlu 本地模型适配器
=====================
把 Zhanlu（Kilo Code 系 AI 编辑器）自带的 zl CLI 包装成池内通道。

与 MobileWork 不同，Zhanlu 没有裸的 OpenAI 兼容代理：
  - 上游网关 ecloud.10086.cn 的 key 在 CLI 内部持有，配置里拿到的是脱敏值，无法直连转发；
  - 唯一可用的本地接口是 `zl serve` 暴露的 Kilo HTTP API（/session, /session/{id}/message），
    鉴权为 Authorization: Basic base64("zhanlu:<password>")。
因此本适配器：
  - 自起并托管一个 `zl serve`（随机端口 + 自生成 password），复用 Zhanlu 已登录态；
  - 每次请求新建临时 session，完成后不删（Kilo 无删除端点也不污染用户会话：这些 session
    出现在 global 项目下、标题 New session，可在 Zhanlu 里忽略；不读写用户已有 session）；
  - 用 agent="build" / variant="none" 尽量降低 agent 系统提示开销；
  - 把 OpenAI 请求体转换为 Kilo message parts，响应再转回 OpenAI 格式；
  - 流式：Kilo 的 ?stream=true 实际仍一次性返回完整 JSON，这里自行切成 OpenAI SSE 分片。

重要口径：Kilo 的 info.tokens.input 是「本轮新增输入」，而 breakdown 里的 system/rules/
skills/tools 与 cache.read 是 agent 框架开销（每轮固定 ~2 万），不是模型调用的真实成本。
本适配器回吐 prompt_tokens=info.tokens.input、completion_tokens=info.tokens.output，
不把 agent 框架缓存计入中转的 token 统计。

依赖：仅 Python 标准库。
"""
import base64
import json
import os
import re
import secrets
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request

from base import Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED

# 默认暴露的模型表。key = 对外模型名（不含 zhanlu- 前缀），value = Kilo 的 modelID。
# modelID 与 `zl models` 输出一致（providerID=zhanlu）。
DEFAULT_MODELS = {
    "deepseek-v4.1-flash": "moma/deepseek-v4.1-flash",
    "deepseek-latest-flash": "moma/deepseek-latest-flash",
    "glm-5.3": "moma/glm-5.3",
    "glm-5.3-flash": "moma/glm-5.3-flash",
    "qwen3.6-35b-a3b": "moma/qwen3.6-35b-a3b",
}

_CONTEXT_DEFAULT = 196608  # 与 MobileWork MOMA 系列一致；Zhanlu 未公开更精确值


class ZhanluAdapter(Adapter):
    kind = "zhanlu"

    def __init__(self, cid, name, priority, zl_path=None, model_table=None,
                 timeout=600.0, name_prefix="zhanlu-", agent="build", variant="none",
                 startup_timeout=40.0, workdir=None):
        super().__init__(cid, name, priority, timeout=timeout)
        self.zl_path = os.path.expandvars(os.path.expanduser(zl_path or ""))
        self.model_table = dict(model_table or DEFAULT_MODELS)
        self.name_prefix = name_prefix or ""
        self.agent = agent
        self.variant = variant
        self.startup_timeout = float(startup_timeout)
        self.workdir = os.path.expandvars(os.path.expanduser(workdir or "")) if workdir else None
        self._proc = None
        self._port = None
        self._password = None
        self._auth = None
        self._lock = threading.Lock()
        self._last_start_error = ""
        # 进程退出时回收自起的 zl serve，避免留下孤儿进程占端口/共享登录态
        import atexit
        atexit.register(self._cleanup)

    def _cleanup(self):
        proc = getattr(self, "_proc", None)
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
            except Exception:
                pass
            try:
                proc.wait(timeout=3)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass

    def __del__(self):
        try:
            self._cleanup()
        except Exception:
            pass

    @classmethod
    def from_config(cls, cid, ch):
        mt = dict(DEFAULT_MODELS)
        for k, v in (ch.get("models") or {}).items():
            mt[k] = v if isinstance(v, str) else v.get("model_id") or k
        return cls(
            cid=cid,
            name=ch.get("name") or "Zhanlu 本地 CLI",
            priority=ch.get("priority", 10),
            zl_path=ch.get("zl_path", ""),
            model_table=mt,
            timeout=float(ch.get("timeout", 600)),
            name_prefix=ch.get("name_prefix", "zhanlu-"),
            agent=ch.get("agent", "build"),
            variant=ch.get("variant", "none"),
            startup_timeout=float(ch.get("startup_timeout", 40)),
            workdir=ch.get("workdir", ""),
        )

    # ---------------------------------------------------------------- 进程托管

    def _default_zl_path(self):
        candidates = [
            r"X:/opengpt/Zhanlu/resources/app/zhanlu-agent/bin/zl.exe",
            r"E:/opengpt/Zhanlu/resources/app/zhanlu-agent/bin/zl.exe",
        ]
        for p in candidates:
            if os.path.isfile(p):
                return p
        return candidates[0]

    def _proc_alive(self):
        return self._proc is not None and self._proc.poll() is None

    def _ensure_server(self):
        """懒启动 zl serve；返回 (base_url, auth_header)。并发安全。"""
        with self._lock:
            if self._proc_alive() and self._port:
                return self._base(), self._auth
            self._start_server()
            return self._base(), self._auth

    def _base(self):
        return "http://127.0.0.1:%d" % self._port

    def _start_server(self):
        zl = self.zl_path or self._default_zl_path()
        if not os.path.isfile(zl):
            raise UpstreamError(
                UPSTREAM_UNAVAILABLE,
                "找不到 zl.exe：%s（请在配置里设置 zhanlu 通道的 zl_path）" % zl)
        password = "zlpool-" + secrets.token_hex(16)
        auth = "Basic " + base64.b64encode(("zhanlu:" + password).encode()).decode()
        env = dict(os.environ)
        env["ZL_SERVER_PASSWORD"] = password
        env["ZL_SERVER_USERNAME"] = "zhanlu"
        env["ZL_DISABLE_SHARE"] = "1"
        env["ZL_CLIENT"] = "llm-api-pool"
        env["MIMALLOC_PURGE_DELAY"] = "0"
        cwd = self.workdir or os.path.dirname(zl)
        creation = 0
        if os.name == "nt":
            creation = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        try:
            proc = subprocess.Popen(
                [zl, "serve", "--port", "0"],
                cwd=cwd, env=env,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                creationflags=creation,
            )
        except OSError as exc:
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "启动 zl serve 失败：%r" % exc)

        # 从 stdout 抓 "listening on http://127.0.0.1:<port>"
        port = None
        deadline = time.time() + self.startup_timeout
        buf = b""
        while time.time() < deadline:
            if proc.poll() is not None:
                tail = ""
                try:
                    tail = proc.stdout.read().decode("utf-8", "replace")[-300:]
                except Exception:
                    pass
                raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                    "zl serve 启动即退出：%s" % tail)
            # 非阻塞读一行
            try:
                import select
                ready = select.select([proc.stdout], [], [], 0.2)[0]
            except Exception:
                ready = [proc.stdout]
            if ready:
                line = proc.stdout.readline()
                if line:
                    buf += line
                    m = re.search(rb"127\.0\.0\.1:(\d+)", line)
                    if m:
                        port = int(m.group(1))
                        break
            else:
                time.sleep(0.05)
        if port is None:
            try:
                proc.terminate()
            except Exception:
                pass
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "zl serve 在 %.0fs 内未报出监听端口" % self.startup_timeout)

        self._proc, self._port, self._password, self._auth = proc, port, password, auth
        self._last_start_error = ""

    # ---------------------------------------------------------------- HTTP

    def _request(self, method, path, payload=None, auth=None, base=None):
        if auth is None or base is None:
            base, auth = self._ensure_server()
        data = None
        headers = {"Authorization": auth, "Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
        try:
            resp = urllib.request.urlopen(req, timeout=self.timeout)
            raw = resp.read()
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")
            except Exception:
                pass
            if exc.code in (401, 403):
                # 可能是旧进程换了密码，丢弃后下次重建
                self._proc, self._port, self._auth = None, None, None
                raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                    "Zhanlu serve 鉴权失败 HTTP %s：%s" % (exc.code, detail[:300]),
                                    status=exc.code)
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "Zhanlu serve 返回 HTTP %s：%s" % (exc.code, detail[:300]),
                                status=exc.code)
        except urllib.error.URLError as exc:
            self._proc, self._port, self._auth = None, None, None
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "无法连接 Zhanlu serve：%r" % exc.reason)
        except (TimeoutError, socket.timeout) as exc:
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "Zhanlu serve 超时：%r" % exc)
        try:
            return json.loads(raw.decode("utf-8", "replace"))
        except ValueError:
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "Zhanlu serve 返回非 JSON：%s"
                                % raw[:200].decode("utf-8", "replace"))

    def _new_session(self, base, auth):
        return self._request("POST", "/session", {}, auth=auth, base=base)

    # ---------------------------------------------------------------- 模型

    def _resolve(self, client_model):
        key = (client_model or "").strip()
        prefix = self.name_prefix
        if prefix and key.startswith(prefix):
            key = key[len(prefix):]
        if key in self.model_table:
            return key, self.model_table[key]
        # 允许直接用 modelID（moma/xxx）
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
            {"id": self.name_prefix + short, "object": "model", "created": now,
             "owned_by": "zhanlu", "description": "Zhanlu 本地 CLI（" + mid + "）",
             "context_length": _CONTEXT_DEFAULT}
            for short, mid in self.model_table.items()
        ]

    def health(self):
        try:
            base, auth = self._ensure_server()
            self._request("GET", "/config", auth=auth, base=base)
            return {"ok": True, "detail": "zl serve %s 可达" % base}
        except UpstreamError as e:
            return {"ok": False, "detail": e.message}
        except Exception as e:
            return {"ok": False, "detail": repr(e)}

    # ---------------------------------------------------------------- 请求体转换

    @staticmethod
    def _messages_to_parts(messages):
        """OpenAI messages -> Kilo parts（文本）。system 指令合并到首条 user 文本前。"""
        system_texts = []
        turns = []
        for m in messages or []:
            role = (m.get("role") or "").strip()
            content = m.get("content")
            if isinstance(content, list):
                # 只取 text 部分；图片等暂不支持
                content = "\n".join(
                    str(x.get("text", "")) for x in content
                    if isinstance(x, dict) and x.get("type") == "text"
                )
            text = "" if content is None else str(content)
            if role == "system":
                if text:
                    system_texts.append(text)
                continue
            if role not in ("user", "assistant"):
                continue
            turns.append((role, text))
        if not turns:
            turns.append(("user", ""))
        # 合并 system 到第一条 user，避免额外一轮
        if system_texts:
            sys = "\n\n".join(system_texts)
            for i, (role, text) in enumerate(turns):
                if role == "user":
                    turns[i] = (role, "[系统指令]\n" + sys + "\n\n" + text)
                    break
        # 每轮一条 text part；Kilo message API 按 parts 顺序作为一轮输入
        parts = []
        for role, text in turns:
            prefix = "" if role == "user" else "[上一轮助手回复]\n"
            parts.append({"type": "text", "text": prefix + text})
        return parts

    @staticmethod
    def _extract_text(data):
        chunks = []
        for p in (data.get("parts") or []):
            if p.get("type") == "text" and p.get("text"):
                chunks.append(str(p["text"]))
        return "".join(chunks)

    @staticmethod
    def _sse_chunks(text, model):
        """把完整文本切成 OpenAI SSE 分片（按行/句，模拟流式）。"""
        import uuid
        rid = "chatcmpl-" + uuid.uuid4().hex[:12]
        # 按换行切、再按 ~24 字切片，保证有多次 delta
        pieces = []
        for line in text.splitlines(keepends=True):
            if len(line) <= 24:
                pieces.append(line)
            else:
                for i in range(0, len(line), 24):
                    pieces.append(line[i:i + 24])
        if not pieces:
            pieces = [""]

        def gen():
            def frame(delta, finish=None):
                obj = {
                    "id": rid, "object": "chat.completion.chunk", "created": int(time.time()),
                    "model": model,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                }
                return ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8")

            yield frame({"role": "assistant", "content": ""})
            for p in pieces:
                yield frame({"content": p})
            yield frame({}, "stop")
            yield b"data: [DONE]\n\n"

        return gen()

    # ---------------------------------------------------------------- 核心

    def chat(self, body: dict, stream: bool):
        client_model = (body.get("model") or "").strip()
        short, model_id = self._resolve(client_model)
        if not model_id:
            raise UpstreamError(
                UPSTREAM_REJECTED,
                "未知模型 %r；可用模型：%s"
                % (client_model, ", ".join(self.name_prefix + k for k in self.model_table)),
                status=400)

        base, auth = self._ensure_server()
        session = self._new_session(base, auth)
        sid = session.get("id") if isinstance(session, dict) else None
        if not sid:
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "创建 Zhanlu session 失败：%s" % str(session)[:200])

        payload = {
            "model": {"providerID": "zhanlu", "modelID": model_id},
            "agent": self.agent,
            "variant": self.variant,
            "parts": self._messages_to_parts(body.get("messages")),
        }
        result = self._request("POST", "/session/%s/message" % sid, payload,
                               auth=auth, base=base)
        info = result.get("info") or {}
        text = self._extract_text(result)
        tok = info.get("tokens") or {}
        # 口径：只用本轮 input/output，不把 agent 框架的 cache.read/system/tools 计入
        prompt_tokens = int(tok.get("input") or 0)
        completion_tokens = int(tok.get("output") or 0)
        usage = {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        }
        source_model = model_id
        if stream:
            return self._sse_chunks(text, source_model), source_model, usage

        import uuid
        return {
            "id": "chatcmpl-" + uuid.uuid4().hex[:12],
            "object": "chat.completion",
            "created": int(time.time()),
            "model": source_model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": text, "refusal": None},
                "finish_reason": "stop",
            }],
            "usage": usage,
        }, source_model, usage
