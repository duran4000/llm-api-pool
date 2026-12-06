"""
DeepSeek 网页桥接适配器
======================
把 chat.deepseek.com 网页端（需账号）封装成池内通道，完整移植自
deepseek2api/bridge.py 的成熟逻辑：

链路：登录(手机号/邮箱+密码) -> 建会话 -> 领 PoW 挑战 -> wasm 解题 ->
      completion(SSE) -> OpenAI 格式

包含：
  - DeepSeekClient（登录/token 失效自动重登/建会话/PoW/上传图片/completion）
  - wasm PoW 求解（sha3_wasm_bg）
  - 风控保护 _WebGuard（串行 + 最小间隔抖动 + 预算封顶 + 禁言持久化）
  - OpenAI messages -> DeepSeek prompt 转换（工具调用降级为提示词注入）
  - SSE 新协议解析（fragments SET/APPEND，兼容老协议）
  - 工具调用三层自修复（模糊标记/JSON 修复/工具定义校验）
  - 通道内自动重试：工具格式异常 -> 精简历史重试；空响应 -> 精简短历史重试

对外错误分类（供池子决策）：
  - 网络不可达/HTTP 5xx/登录失败            -> UPSTREAM_UNAVAILABLE（熔断+切换）
  - 命中风控/禁言/预算超限                  -> RISK_COOLDOWN（降温+切换）
  - 空响应/工具格式异常（重试后仍失败）      -> SOFT_ERROR（切换，不熔断）
  - 请求体本身非法（未知模型等）             -> UPSTREAM_REJECTED
"""
import base64
import ctypes
import json
import logging
import random
import struct
import threading
import time
import uuid
import re as _re
from pathlib import Path
from typing import Optional

from curl_cffi import requests, CurlMime  # requests 指向 curl_cffi（支持 impersonate）
from wasmtime import Store, Linker, Module

from base import (
    Adapter, UpstreamError,
    UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED, RISK_COOLDOWN, SOFT_ERROR,
)
from common import estimate_tokens

log = logging.getLogger("pool.web")

# ---------------------------------------------------------------- 协议常量

DEEPSEEK_HOST = "chat.deepseek.com"
LOGIN_URL = f"https://{DEEPSEEK_HOST}/api/v0/users/login"
CREATE_SESSION_URL = f"https://{DEEPSEEK_HOST}/api/v0/chat_session/create"
CREATE_POW_URL = f"https://{DEEPSEEK_HOST}/api/v0/chat/create_pow_challenge"
COMPLETION_URL = f"https://{DEEPSEEK_HOST}/api/v0/chat/completion"
UPLOAD_FILE_URL = f"https://{DEEPSEEK_HOST}/api/v0/file/upload_file"
FETCH_FILES_URL = f"https://{DEEPSEEK_HOST}/api/v0/file/fetch_files"

BASE_HEADERS = {
    "Host": DEEPSEEK_HOST,
    "User-Agent": "DeepSeek/2.5.0 Android/35",
    "Accept": "application/json, text/plain, */*",
    "Accept-Encoding": "gzip",
    "Content-Type": "application/json",
    "x-client-platform": "android",
    "x-client-version": "2.5.0",
    "x-client-locale": "zh_CN",
    "x-client-bundle-id": "com.deepseek.chat",
    "x-client-os": "android",
    "x-client-timezone-offset": "28800",
    "accept-charset": "UTF-8",
}
IMPERSONATE = "safari15_3"

# 工具调用标记（网页端不原生支持 function calling，用提示词引导模型输出标记）
TOOL_CALL_START = "<|tool▁calls▁begin|>"
TOOL_CALL_END = "<|tool▁calls▁end|>"

# 上下文窗口控制
CONTEXT_WINDOW = 1024 * 1024
SAFE_INPUT_TOKENS = 900 * 1024
MODEL_MAX_OUTPUT = {
    "deepseek-chat": 8192,
    "deepseek-reasoner": 32768,
}

# 熔断/风控标记
_RISK_MARKERS = (
    "muted", "禁言", "too_many_requests", "too many requests", "40003",
    "risk_device", "biz_code=11", "biz_code=14", "rate limit", "captcha",
    "验证码", "频繁",
)
_UNREACHABLE_MARKERS = (
    "connectionerror", "connecttimeout", "readtimeout", "timeouterror",
    "connection aborted", "connection refused", "name or service not known",
    "failed to resolve", "tunnel connection failed", "proxyerror",
    "sslerror", "certificate", "max retries exceeded",
    "http 502", "http 503", "http 504", "http 500",
)
_NETWORK_EXC_TYPES = (
    "ConnectionError", "ConnectTimeout", "ReadTimeout", "Timeout",
    "SSLError", "ProxyError", "ChunkedEncodingError",
)

# 对话控制标记（不是工具调用标记，需清除）
_CONTROL_TOKEN_RE = _re.compile(
    r"<[｜|]\s*(?:Assistant|User|System|end[▁_]of[▁_]sentence|"
    r"tool[▁_]outputs?[▁_](?:begin|end))\s*[｜|]>",
    _re.I,
)

# ---------------------------------------------------------------- PoW


def _compute_pow_answer(algorithm, challenge_str, salt, difficulty, expire_at,
                        signature, target_path, wasm_path) -> Optional[int]:
    if algorithm != "DeepSeekHashV1":
        raise ValueError(f"不支持的 PoW 算法: {algorithm}")
    prefix = f"{salt}_{expire_at}_"
    store = Store()
    linker = Linker(store.engine)
    with open(wasm_path, "rb") as f:
        wasm_bytes = f.read()
    module = Module(store.engine, wasm_bytes)
    instance = linker.instantiate(store, module)
    exports = instance.exports(store)
    memory = exports["memory"]
    add_to_stack = exports["__wbindgen_add_to_stack_pointer"]
    alloc = exports["__wbindgen_export_0"]
    wasm_solve = exports["wasm_solve"]

    def write_memory(offset, data):
        base = ctypes.cast(memory.data_ptr(store), ctypes.c_void_p).value
        ctypes.memmove(base + offset, data, len(data))

    def read_memory(offset, size):
        base = ctypes.cast(memory.data_ptr(store), ctypes.c_void_p).value
        return ctypes.string_at(base + offset, size)

    def encode_string(text):
        data = text.encode("utf-8")
        ptr_val = alloc(store, len(data), 1)
        ptr = int(ptr_val.value) if hasattr(ptr_val, "value") else int(ptr_val)
        write_memory(ptr, data)
        return ptr, len(data)

    retptr = add_to_stack(store, -16)
    p_ch, l_ch = encode_string(challenge_str)
    p_pre, l_pre = encode_string(prefix)
    wasm_solve(store, retptr, p_ch, l_ch, p_pre, l_pre, float(difficulty))
    status = struct.unpack("<i", read_memory(retptr, 4))[0]
    value = struct.unpack("<d", read_memory(retptr + 8, 8))[0]
    add_to_stack(store, 16)
    if status == 0:
        return None
    return int(value)


# ---------------------------------------------------------------- DeepSeek 客户端


class DeepSeekClient:
    def __init__(self, account, timeout=120.0, wasm_path=None):
        self.account = account
        self._token = account.get("token", "")
        self._lock = threading.Lock()
        self.timeout = timeout
        self.wasm_path = wasm_path or (Path(__file__).resolve().parent.parent
                                       / "web_proto" / "sha3_wasm_bg.7b9ca65ddd.wasm")

    def login(self, force=False) -> str:
        with self._lock:
            if self._token and not force:
                return self._token
            payload = {
                "mobile": self.account.get("mobile", ""),
                "area_code": None,
                "password": self.account.get("password", ""),
                "device_id": self.account.get("device_id", "deepseek_to_api"),
                "os": "android",
            }
            if self.account.get("email") and not self.account.get("mobile"):
                payload = {
                    "email": self.account["email"],
                    "password": self.account.get("password", ""),
                    "device_id": self.account.get("device_id", "deepseek_to_api"),
                    "os": "android",
                }
            for attempt in range(2):
                r = requests.post(LOGIN_URL, headers=BASE_HEADERS, json=payload,
                                  impersonate=IMPERSONATE, timeout=30)
                d = r.json()
                biz = d.get("data") or {}
                biz_code = biz.get("biz_code")
                if d.get("code") == 0 and biz_code == 11 and attempt == 0:
                    log.warning("device_id 被风控(RISK_DEVICE_DETECTED)，尝试自动重抓...")
                    try:
                        import auto_device
                        res = auto_device.grab_device_id(headless=True)
                        if res.get("device_id"):
                            payload["device_id"] = res["device_id"]
                            self.account["device_id"] = res["device_id"]
                            continue
                    except Exception as e:
                        log.warning(f"自动重抓 device_id 失败: {e}")
                biz_data = biz.get("biz_data") or {}
                token_ok = (biz_data.get("user") or {}).get("token")
                if d.get("code") == 0 and (biz_code in (0, None)) and token_ok:
                    break
                raise RuntimeError(
                    f"登录失败: code={d.get('code')} biz_code={biz_code} "
                    f"msg={d.get('msg') or biz.get('biz_msg')}")
            token = biz["biz_data"]["user"]["token"]
            self._token = token
            self.account["token"] = token
            log.info("登录成功，已获取 token")
            return token

    def auth_headers(self, token):
        return {**BASE_HEADERS, "authorization": f"Bearer {token}"}

    def _request(self, method, url, token=None, **kwargs):
        for attempt in range(2):
            tok = token or self.login()
            h = self.auth_headers(tok)
            h.update(kwargs.pop("headers", {}))
            r = requests.request(method, url, headers=h, impersonate=IMPERSONATE,
                                 timeout=kwargs.pop("timeout", 40), **kwargs)
            if r.status_code == 200:
                d = r.json() if ("json" in kwargs or "data" in kwargs) else None
                if d is not None and d.get("code") in (40003, 40002):
                    token = None
                    self.login(force=True)
                    continue
                return r
            token = None
            self.login(force=True)
        return r

    def create_session(self) -> str:
        r = self._request("POST", CREATE_SESSION_URL, json={"agent": "chat"})
        d = r.json()
        if d.get("code") != 0:
            raise RuntimeError(f"创建会话失败: {d.get('code')} {d.get('msg')}")
        biz = d["data"]["biz_data"]
        sid = biz.get("chat_session", {}).get("id") or biz.get("id")
        if not sid:
            raise RuntimeError("创建会话响应缺少 session id")
        return sid

    def get_pow_header(self, target_path: str = "/api/v0/chat/completion") -> str:
        for attempt in range(2):
            token = self.login()
            h = self.auth_headers(token)
            r = requests.post(CREATE_POW_URL, headers=h,
                              json={"target_path": target_path},
                              impersonate=IMPERSONATE, timeout=30)
            d = r.json()
            if d.get("code") in (40003, 40002) and attempt == 0:
                log.warning("领取 PoW 遇 token 失效，强制重登后重试")
                self.login(force=True)
                continue
            break
        if d.get("code") != 0:
            raise RuntimeError(f"领取 PoW 失败: {d.get('code')} {d.get('msg')}")
        ch = d["data"]["biz_data"]["challenge"]
        answer = _compute_pow_answer(
            ch["algorithm"], ch["challenge"], ch["salt"], ch["difficulty"],
            ch["expire_at"], ch["signature"], target_path, self.wasm_path)
        if answer is None:
            raise RuntimeError("PoW 求解失败")
        pow_dict = {
            "algorithm": ch["algorithm"], "challenge": ch["challenge"],
            "salt": ch["salt"], "answer": answer,
            "signature": ch["signature"], "target_path": ch["target_path"],
        }
        return base64.b64encode(
            json.dumps(pow_dict, separators=(",", ":")).encode()).decode()

    def upload_file(self, filename, content_type, data) -> str:
        pow_header = self.get_pow_header("/api/v0/file/upload_file")
        token = self.login()
        h = self.auth_headers(token)
        h["x-ds-pow-response"] = pow_header
        h.pop("Content-Type", None)
        h.pop("content-type", None)
        mime = requests.CurlMime()
        mime.addpart(name="file", filename=filename,
                     content_type=content_type, data=data)
        r = requests.post(UPLOAD_FILE_URL, headers=h,
                          multipart=mime, impersonate=IMPERSONATE, timeout=60)
        if r.status_code != 200:
            raise RuntimeError(f"上传文件失败 HTTP {r.status_code}: {r.text[:200]}")
        d = r.json()
        if d.get("code") != 0:
            raise RuntimeError(f"上传文件失败: code={d.get('code')} msg={d.get('msg')}")
        inner = d.get("data") or {}
        if inner.get("biz_code") == 14 or (inner.get("biz_msg") or "").lower().startswith("user is muted"):
            until = (inner.get("biz_data") or {}).get("mute_until")
            raise RuntimeError(f"网页端账号被禁言(user is muted)，mute_until={until}")
        biz = inner.get("biz_data") or {}
        file_id = biz.get("id")
        if not file_id:
            raise RuntimeError(f"上传响应缺少 file_id: {str(d)[:200]}")
        h2 = self.auth_headers(token)
        for _ in range(12):
            try:
                fr = requests.get(FETCH_FILES_URL, headers=h2,
                                  params={"file_ids": file_id},
                                  impersonate=IMPERSONATE, timeout=20)
                fd = fr.json()
                files = ((fd.get("data") or {}).get("biz_data") or {}).get("files") or []
                if files:
                    status = files[0].get("status")
                    if status == "SUCCESS":
                        return file_id
                    if status == "FAILED":
                        raise RuntimeError(f"文件解析失败: {files[0].get('error_code')}")
            except RuntimeError:
                raise
            except Exception:
                pass
            time.sleep(1)
        log.warning(f"fetch_files 轮询超时，仍使用 file_id={file_id}")
        return file_id

    def completion(self, prompt, sid, thinking=False, search=False, ref_file_ids=None):
        pow_header = self.get_pow_header()
        token = self.login()
        h = self.auth_headers(token)
        h["x-ds-pow-response"] = pow_header
        payload = {
            "chat_session_id": sid,
            "parent_message_id": None,
            "prompt": prompt,
            "ref_file_ids": ref_file_ids or [],
            "thinking_enabled": thinking,
            "search_enabled": search,
        }
        r = requests.post(COMPLETION_URL, headers=h, json=payload,
                          stream=True, impersonate=IMPERSONATE, timeout=180)
        if r.status_code != 200:
            raise RuntimeError(f"completion 失败 HTTP {r.status_code}: {r.text[:300]}")
        return r


# ---------------------------------------------------------------- 风控保护


class _WebGuard:
    def __init__(self, cfg, persist_cb=None):
        self.enabled = bool(cfg.get("enabled", True))
        self.min_interval = float(cfg.get("min_interval", 10.0))
        self.upload_interval = float(cfg.get("upload_interval", 45.0))
        self.jitter_ratio = float(cfg.get("jitter_ratio", 0.25))
        self.risk_cooldown = float(cfg.get("risk_cooldown", 300))
        self.max_queue_wait = float(cfg.get("max_queue_wait", 30.0))
        self.max_per_hour = int(cfg.get("max_per_hour", 200))
        self.max_per_day = int(cfg.get("max_per_day", 800))
        self.prompt_budget = int(cfg.get("prompt_budget", 28000))
        self.cooldown_until = float(cfg.get("muted_until", 0) or 0)
        self.reason = str(cfg.get("muted_reason", "") or "")
        self.persist_cb = persist_cb or (lambda until, reason: None)
        self.throttle_lock = threading.Lock()
        self.lock = threading.Lock()
        self.last_ts = 0.0
        self.hits = 0
        self.req_ts = []

    def wait_turn(self, with_image=False):
        if not self.enabled:
            return
        with self.lock:
            now = time.time()
            self.req_ts = [t for t in self.req_ts if now - t < 86400]
            hour_n = sum(1 for t in self.req_ts if now - t < 3600)
            if hour_n >= self.max_per_hour:
                raise RuntimeError(
                    f"web_budget_exceeded: 近1小时 web 请求已达上限 {self.max_per_hour} 次"
                    f"（宁慢勿风控，请稍后再发或新建会话）")
            if len(self.req_ts) >= self.max_per_day:
                raise RuntimeError(
                    f"web_budget_exceeded: 近24小时 web 请求已达上限 {self.max_per_day} 次")
        base = self.upload_interval if with_image else self.min_interval
        need = base * random.uniform(1 - self.jitter_ratio, 1 + self.jitter_ratio)
        # 队列上限：多个 agent 同时打 web 时，超出等待窗口的请求直接快速失败，
        # 让池子切换其它供应商，而不是把所有线程都堆在节流锁上把整体延迟拖爆。
        if not self.throttle_lock.acquire(timeout=max(0.1, self.max_queue_wait)):
            raise RuntimeError("web_budget_exceeded: 网页端并发排队超时，请稍后重试或改用其它供应商")
        try:
            gap = need - (time.time() - self.last_ts)
            if gap > 0:
                time.sleep(gap)
            self.last_ts = time.time()
            with self.lock:
                self.req_ts.append(self.last_ts)
        finally:
            self.throttle_lock.release()

    def in_cooldown(self):
        return self.enabled and time.time() < self.cooldown_until

    def cooldown_remaining(self):
        return max(0, int(self.cooldown_until - time.time()))

    def mark_risk(self, reason, cooldown=None):
        cd = self.risk_cooldown if cooldown is None else cooldown
        with self.lock:
            self.cooldown_until = max(self.cooldown_until, time.time() + cd)
            self.reason = str(reason)[:200]
            self.hits += 1
            until, saved = self.cooldown_until, self.reason
        if cd >= self.risk_cooldown:
            try:
                self.persist_cb(until, saved)
            except Exception:
                pass
        log.warning(f"网页端风控保护：冷却 {int(cd)}s（{self.reason}），期间自动切换其它通道")

    def clear_risk(self):
        with self.lock:
            self.cooldown_until = 0.0
            self.reason = ""
        try:
            self.persist_cb(0, "")
        except Exception:
            pass

    def snapshot(self):
        with self.lock:
            now = time.time()
            return {
                "enabled": self.enabled,
                "requests_last_hour": sum(1 for t in self.req_ts if now - t < 3600),
                "requests_last_day": sum(1 for t in self.req_ts if now - t < 86400),
                "cooldown_remaining": max(0, int(self.cooldown_until - time.time())),
                "reason": self.reason,
                "risk_hits": self.hits,
                "prompt_budget": self.prompt_budget,
            }


def _risk_cooldown(e) -> Optional[float]:
    s = f"{type(e).__name__} {e}".lower()
    if not any(k in s for k in _RISK_MARKERS):
        return None
    m = _re.search(r"mute_until[=:]\s*(\d{10,13})", str(e))
    if m:
        ts = int(m.group(1))
        if ts > 1e12:
            ts /= 1000
        return max(300.0, min(ts - time.time() + 60, 25 * 3600))
    return 300.0


def _is_unreachable(e) -> bool:
    if type(e).__name__ in _NETWORK_EXC_TYPES:
        return True
    s = f"{type(e).__name__} {e}".lower()
    if any(k in s for k in _UNREACHABLE_MARKERS):
        return True
    m = _re.search(r"completion 失败 http (\d{3})", s)
    if m and int(m.group(1)) >= 500:
        return True
    return False


# ---------------------------------------------------------------- 消息格式化


def _content_text(content):
    if isinstance(content, list):
        return "\n".join(i.get("text", "") for i in content if i.get("type") == "text")
    return str(content or "")


def _iter_image_urls(messages):
    for m in messages or []:
        c = m.get("content")
        if not isinstance(c, list):
            continue
        for item in c:
            if not isinstance(item, dict):
                continue
            ty = str(item.get("type", "")).lower()
            if ty in ("image_url", "image", "input_image"):
                iu = item.get("image_url")
                url = (iu.get("url") if isinstance(iu, dict) else iu) or item.get("url") or ""
                if url:
                    yield url


def _has_image_input(messages):
    return any(_iter_image_urls(messages))


def _extract_images(messages, limit=6):
    import mimetypes
    images, errors = [], []
    for idx, url in enumerate(_iter_image_urls(messages)):
        if len(images) >= limit:
            break
        try:
            if url.startswith("data:"):
                head, _, b64 = url.partition(",")
                mime = head[5:].split(";")[0] or "image/png"
                data = base64.b64decode(b64)
                ext = (mimetypes.guess_extension(mime) or ".png").lstrip(".")
            else:
                r = requests.get(url, impersonate=IMPERSONATE, timeout=30)
                if r.status_code != 200:
                    raise RuntimeError(f"HTTP {r.status_code}")
                data = r.content
                mime = r.headers.get("Content-Type", "").split(";")[0] or "image/png"
                ext = (mimetypes.guess_extension(mime) or ".png").lstrip(".")
                if not ext or len(ext) > 5:
                    ext = "png"
            images.append((f"image_{idx}.{ext}", mime, data))
        except Exception as e:
            log.warning(f"图片提取失败（第 {idx+1} 张）: {e}")
            errors.append(str(e))
    return images, errors


def clean_control_tokens(text):
    if not text:
        return text
    return _CONTROL_TOKEN_RE.sub("", text).strip()


def _message_tokens(m):
    n = estimate_tokens(_content_text(m.get("content")))
    for tc in m.get("tool_calls") or []:
        fn = tc.get("function") or {}
        n += estimate_tokens(str(fn.get("name", "")) + str(fn.get("arguments", "")))
    return n


def trim_messages(messages, budget=SAFE_INPUT_TOKENS):
    if not messages:
        return messages, 0
    total = sum(_message_tokens(m) for m in messages)
    if total <= budget:
        return messages, 0
    head = [m for m in messages if m.get("role") == "system"]
    rest = [m for m in messages if m.get("role") != "system"]
    groups, cur = [], []
    for m in rest:
        if m.get("role") == "user" and cur:
            groups.append(cur)
            cur = []
        cur.append(m)
    if cur:
        groups.append(cur)
    used = sum(_message_tokens(m) for m in head)
    keep, dropped = [], 0
    for g in reversed(groups):
        gtok = sum(_message_tokens(m) for m in g)
        if used + gtok <= budget or not keep:
            keep = g + keep
            used += gtok
        else:
            dropped += len(g)
    if dropped:
        log.warning(f"上下文超预算（约 {total} > {budget} tokens），裁剪最早 {dropped} 条历史")
    return head + keep, dropped


def _fmt_assistant(m):
    parts = []
    content = _content_text(m.get("content"))
    if content:
        parts.append(content)
    calls = m.get("tool_calls") or []
    if calls:
        items = []
        for tc in calls:
            fn = tc.get("function") or {}
            args = fn.get("arguments", "{}")
            try:
                args = json.dumps(json.loads(args), ensure_ascii=False)
            except Exception:
                pass
            items.append(json.dumps(
                {"name": fn.get("name", ""),
                 "arguments": json.loads(args) if isinstance(args, str) and args.startswith("{") else args},
                ensure_ascii=False))
        parts.append(f"{TOOL_CALL_START}[{', '.join(items)}]{TOOL_CALL_END}")
    return "\n".join(parts)


def _fmt_tool(m):
    return f"<｜tool▁calls▁end｜>{_content_text(m.get('content'))}<｜tool▁output▁end｜>"


def build_tool_instruction(messages, tools, tool_choice="auto"):
    if not tools:
        return ""
    if tool_choice == "none" or (isinstance(tool_choice, dict) and tool_choice.get("type") == "none"):
        return ""
    lines = [
        "**工具调用格式 — 请严格遵守：**",
        "",
        f"将 JSON 数组包裹在工具调用标记中：",
        f"{TOOL_CALL_START}[{{\"name\": \"工具名\", \"arguments\": {{参数JSON}}}}]{TOOL_CALL_END}",
        "",
        "**规则：**",
        "1. 决定调用工具时，你的响应中只允许出现工具调用文本本身，禁止任何解释、前缀、总结、问候语。",
        f"2. JSON 数组必须以 {TOOL_CALL_START} 开头、以 {TOOL_CALL_END} 结尾。",
        "3. 所有工具调用放在一个 JSON 数组中，多个调用用逗号分隔。",
        f"4. 输出 {TOOL_CALL_END} 后立即停止，不要添加任何文字。",
        "5. 不要包裹在 markdown 代码块中，字符串参数值必须用双引号。",
        f"6. 决定调用工具时，输出的第一个非空白字符必须是 {TOOL_CALL_START}。",
        f"7. 整个响应中只能出现一个 {TOOL_CALL_START} 块，不要重复输出。",
        "8. 不要把工具调用放在思考内容里。",
        "",
        "你可以使用以下工具：",
    ]
    for tool in tools:
        fn = tool.get("function") or {}
        name = fn.get("name", "")
        desc = (fn.get("description") or "").strip()
        params = fn.get("parameters") or {}
        lines.append(f"- **{name}** (function):")
        lines.append(f"  - 参数 (JSON Schema): {json.dumps(params, ensure_ascii=False)}")
        if desc:
            lines.append(f"  - 简要说明: {desc}")
    if tool_choice == "required" or (isinstance(tool_choice, dict) and tool_choice.get("type") == "required"):
        lines.append("**注意：你必须调用一个或多个工具。**")
    elif isinstance(tool_choice, dict) and tool_choice.get("type") == "function":
        n = (tool_choice.get("function") or {}).get("name", "")
        lines.append(f"**注意：你必须调用 '{n}' 工具。**")
    return "\n".join(lines) + "\n\n"


def build_prompt(messages, tools=None, tool_choice="auto"):
    processed = []
    for m in messages:
        role = m.get("role", "")
        if role == "tool":
            processed.append((role, _fmt_tool(m)))
        elif role == "assistant" and (m.get("tool_calls") or m.get("function_call")):
            processed.append((role, _fmt_assistant(m)))
        else:
            processed.append((role, _content_text(m.get("content"))))
    if not processed:
        return ""
    merged = [processed[0]]
    for role, text in processed[1:]:
        if role == merged[-1][0] and role != "tool":
            merged[-1] = (role, merged[-1][1] + "\n\n" + text)
        else:
            merged.append((role, text))
    parts = []
    for idx, (role, text) in enumerate(merged):
        if role == "assistant":
            parts.append(f"<｜Assistant｜>{text}")
        elif role in ("user", "system"):
            parts.append(text if idx == 0 else f"<｜User｜>{text}")
        else:
            parts.append(text)
    instruction = build_tool_instruction(messages, tools, tool_choice)
    return instruction + "".join(parts)


def build_retry_prompt(messages, tools=None, tool_choice="auto"):
    sys_msgs = [m for m in messages if m.get("role") == "system"]
    rest = [m for m in messages if m.get("role") != "system"]
    keep = sys_msgs + rest[-4:]
    dropped = len(messages) - len(keep)
    return build_prompt(keep, tools=tools, tool_choice=tool_choice), dropped


def fit_prompt_to_budget(messages, tools=None, tool_choice="auto", budget=None):
    budget = budget or 28000
    prompt = build_prompt(messages, tools=tools, tool_choice=tool_choice)
    original = estimate_tokens(prompt)
    if original <= budget:
        return prompt, 0, original
    trimmed = messages
    for scale in (0.95, 0.85, 0.7, 0.5, 0.3):
        trimmed, _ = trim_messages(messages, budget=int(budget * scale))
        prompt = build_prompt(trimmed, tools=tools, tool_choice=tool_choice)
        if estimate_tokens(prompt) <= budget:
            dropped = len(messages) - len(trimmed)
            log.warning(f"prompt 约 {original} tokens 超过 web 安全预算 {budget}，"
                        f"发送前裁剪，丢弃最早 {dropped} 条历史")
            return prompt, dropped, original
    prompt, dropped = build_retry_prompt(messages, tools=tools, tool_choice=tool_choice)
    log.warning(f"prompt 约 {original} tokens 严重超限，降级为 system + 最近4条（丢弃 {dropped} 条）")
    return prompt, dropped, original


# ---------------------------------------------------------------- SSE 解析

THINK_TYPES = {"THINK", "THINKING"}
RESPONSE_TYPES = {"RESPONSE", "TEMPLATE_RESPONSE", "CONTENT"}


def _kind_to_delta(ty):
    if ty in THINK_TYPES:
        return "think"
    if ty in RESPONSE_TYPES:
        return "content"
    return None


def parse_sse_stream(resp, state):
    fragments = state["fragments"]
    done = {"v": False}

    def emit_delta(ty, text):
        if not text:
            return
        kind = _kind_to_delta(ty)
        if kind:
            state["emit"](kind, text)

    def apply_list(arr, mode):
        if mode == "replace":
            for i, item in enumerate(arr):
                if not isinstance(item, dict):
                    continue
                ty = item.get("type", "")
                content = item.get("content", "") or ""
                if i < len(fragments):
                    frag = fragments[i]
                    frag["type"] = ty
                    already = len(frag["content"])
                    if content.startswith(frag["content"]) and len(content) > already:
                        extra = content[already:]
                        frag["content"] += extra
                        emit_delta(ty, extra)
                    elif not frag["content"] and content:
                        frag["content"] = content
                        emit_delta(ty, content)
                else:
                    fragments.append({"type": ty, "content": content or ""})
                    emit_delta(ty, content)
            if len(arr) < len(fragments):
                del fragments[len(arr):]
        else:
            for item in arr:
                if not isinstance(item, dict):
                    continue
                ty = item.get("type", "")
                content = item.get("content", "") or ""
                fragments.append({"type": ty, "content": ""})
                emit_delta(ty, content)

    def handle(chunk):
        if not isinstance(chunk, dict):
            return
        v = chunk.get("v")
        if isinstance(v, dict) and "response" in v and isinstance(v["response"], dict):
            frags = v["response"].get("fragments")
            if isinstance(frags, list):
                apply_list(frags, "replace")
            return
        p = chunk.get("p")
        o = chunk.get("o")
        val = chunk.get("v")
        if p is None:
            if isinstance(val, str) and fragments:
                ty = fragments[-1]["type"]
                fragments[-1]["content"] += val
                emit_delta(ty, val)
            return
        if o == "BATCH" and isinstance(val, list):
            for sub in val:
                handle(sub)
            return
        if p == "response/status":
            if val == "FINISHED":
                done["v"] = True
            return
        if p in ("response/quasi_status", "quasi_status"):
            return
        if "search_status" in p or "elapsed" in p or "usage" in p or "token_usage" in p:
            return
        if p in ("response/fragments/-1/content", "/response/fragments/-1/content"):
            if isinstance(val, str) and fragments:
                ty = fragments[-1]["type"]
                fragments[-1]["content"] += val
                emit_delta(ty, val)
            return
        if p in ("response/fragments", "/response/fragments"):
            if isinstance(val, dict):
                val = [val]
            if isinstance(val, list):
                apply_list(val, "append" if o == "APPEND" else "replace")
            return
        if p == "response/content" and isinstance(val, str):
            state["emit"]("content", val)
            return
        if p == "response/thinking_content" and isinstance(val, str):
            state["emit"]("think", val)
            return

    buf = ""
    for raw in resp.iter_content(chunk_size=None):
        if not raw:
            continue
        buf += raw.decode("utf-8", "replace")
        _s = buf.strip()
        if _s.startswith("{") and "biz" in _s:
            try:
                _jd = json.loads(_s)
                _d = _jd.get("data") or {}
                _biz = _d.get("biz_msg") or _jd.get("msg") or ""
                _code = _d.get("biz_code")
                if _biz or (_code not in (None, 0)):
                    _mute = ((_d.get("biz_data") or {}).get("mute_until")
                             or _d.get("mute_until") or "")
                    raise RuntimeError(
                        f"上游业务错误: biz_code={_code} biz_msg={_biz} "
                        f"mute_until={_mute}")
            except json.JSONDecodeError:
                pass
        while "\n" in buf:
            line, buf = buf.split("\n", 1)
            line = line.strip()
            if not line or not line.startswith("data:"):
                continue
            data_str = line[5:].strip()
            if data_str == "[DONE]":
                done["v"] = True
                break
            try:
                handle(json.loads(data_str))
            except Exception as e:
                log.warning(f"解析帧失败: {data_str[:120]} | {e}")
        if done["v"]:
            break
    if buf.strip().startswith("data:"):
        try:
            handle(json.loads(buf.strip()[5:].strip()))
        except Exception:
            pass


# ---------------------------------------------------------------- 工具调用解析

_START_RE = _re.compile(r"<\|\s*tool[\s_▁]*calls?[\s_▁]*begin\s*\|?>", _re.I)
_END_RE = _re.compile(r"<\|\s*tool[\s_▁]*calls?[\s_▁]*end\s*\|?>", _re.I)


def _repair_json(text):
    if not text:
        return None
    candidates = [text]
    if "```" in text:
        t = text.split("```", 2)
        if len(t) > 1:
            inner = t[1].strip()
            if inner.lower().startswith("json"):
                inner = inner[4:].strip()
            elif inner.lower().startswith("javascript"):
                inner = inner[10:].strip()
            candidates.append(inner)
    normalized = (text.replace("，", ",").replace("：", ":")
                  .replace("“", '"').replace("”", '"')
                  .replace("【", "[").replace("】", "]")
                  .replace("｛", "{").replace("｝", "}"))
    candidates.append(normalized)
    single = _re.sub(r"'([^'\\]*)'", r'"\1"', normalized)
    single = _re.sub(r",\s*([}\]])", r"\1", single)
    candidates.append(single)
    bare = _re.sub(r'([{,]\s*)([A-Za-z_][\w-]*)(\s*:)', r'\1"\2"\3', single)
    candidates.append(bare)
    for cand in candidates:
        cand = cand.strip()
        for attempt in (cand, "[" + cand + "]"):
            try:
                return json.loads(attempt)
            except Exception:
                pass
    for cand in candidates:
        s = cand.strip()
        for closer in ("]", "}"):
            pos = s.rfind(closer)
            if pos > 0:
                frag = s[:pos + 1]
                opens = frag.count("[") + frag.count("{")
                closes = frag.count("]") + frag.count("}")
                if opens > closes:
                    frag += "]" * (opens - closes)
                try:
                    return json.loads(frag)
                except Exception:
                    pass
    return None


def parse_tool_calls(content, tools=None):
    if not content or (TOOL_CALL_START not in content and not _START_RE.search(content)):
        return content, []
    text = content
    m = _START_RE.search(text)
    if not m:
        return content, []
    start = m.start()
    m_end = _END_RE.search(text, m.end())
    if m_end:
        end = m_end.start()
        end_len = len(m_end.group(0))
    else:
        end, end_len = len(text), 0
    inner = text[m.end():end].strip()
    items = _repair_json(inner)
    if items is None:
        return content, []
    if isinstance(items, dict):
        items = [items]
    if not isinstance(items, list):
        return content, []
    known = {}
    for t in (tools or []):
        fn = t.get("function") or {}
        if fn.get("name"):
            known[fn["name"]] = fn.get("parameters") or {}
    calls = []
    for item in items:
        if not isinstance(item, dict):
            continue
        fn = item.get("function") or item
        name = fn.get("name", "")
        if not name:
            continue
        if known and name not in known:
            log.warning(f"工具调用校验：未知工具 '{name}'，已跳过")
            continue
        args = fn.get("arguments", fn.get("parameters", {}))
        if isinstance(args, str):
            repaired = _repair_json(args)
            args = repaired if isinstance(repaired, dict) else {}
        if not isinstance(args, dict):
            args = {}
        schema = known.get(name, {}) or {}
        for req in schema.get("required", []) or []:
            if req not in args:
                args[req] = ""
        calls.append({
            "id": "call_" + uuid.uuid4().hex[:24],
            "type": "function",
            "function": {"name": name, "arguments": json.dumps(args, ensure_ascii=False)},
        })
    clean = (text[:start] + text[end + end_len:]).strip()
    if not calls:
        return clean, []
    return clean, calls


def looks_like_tool_attempt(content):
    if not content:
        return False
    if _START_RE.search(content) or _END_RE.search(content):
        return True
    return bool(_re.search(r"tool[_▁\s]*call|<\|?tool|arguments\s*[:：]", content, _re.I))


# ---------------------------------------------------------------- 适配器本体


class WebAdapter(Adapter):
    kind = "web"

    def __init__(self, cid, name, priority, account, guard_cfg=None, timeout=180.0):
        super().__init__(cid, name, priority, timeout=timeout)
        self.account = account
        self.client = DeepSeekClient(account, timeout=timeout)
        self.guard = _WebGuard(guard_cfg or {}, persist_cb=self._persist_guard)

    @classmethod
    def from_config(cls, cid, ch):
        return cls(
            cid=cid,
            name=ch.get("name") or "DeepSeek 网页桥接",
            priority=ch.get("priority", 1),
            account=ch.get("account") or {},
            guard_cfg=ch.get("guard") or {},
            timeout=float(ch.get("timeout", 180)),
        )

    def _persist_guard(self, until, reason):
        """把封禁状态写回 config.json（复用 app 的配置路径）。"""
        from app import CONFIG_PATH, load_config
        try:
            cfg = load_config(CONFIG_PATH)
            found = False
            for c in cfg.get("channels", []):
                if c.get("id") == self.cid:
                    c.setdefault("guard", {})["muted_until"] = int(until)
                    c["guard"]["muted_reason"] = str(reason)[:200]
                    found = True
            if found:
                with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                    json.dump(cfg, f, ensure_ascii=False, indent=2)
        except Exception as e:
            log.warning(f"持久化封禁状态失败: {e}")

    # ---- 能力 ----

    def supports_model(self, model):
        key = (model or "").strip()
        if not key:
            return True
        name = key.split("-")[0] if key.startswith("deepseek-") else key
        return name in ("deepseek", "ds")

    def list_models(self):
        now = 1677610602
        return [
            {"id": "deepseek-chat", "object": "model", "created": now,
             "owned_by": "deepseek", "context_length": CONTEXT_WINDOW,
             "max_tokens": MODEL_MAX_OUTPUT["deepseek-chat"]},
            {"id": "deepseek-reasoner", "object": "model", "created": now,
             "owned_by": "deepseek", "context_length": CONTEXT_WINDOW,
             "max_tokens": MODEL_MAX_OUTPUT["deepseek-reasoner"]},
        ]

    def health(self):
        if self.guard.in_cooldown():
            return {"ok": False, "detail": "风控冷却中，剩余 %ds" % self.guard.cooldown_remaining()}
        return {"ok": True, "detail": "已配置（通道实际可用性以请求为准）"}

    # ---- 请求流 ----

    def _model_flags(self, model):
        thinking = "reasoner" in model or "r1" in model
        search = "search" in model
        return thinking, search

    def chat(self, body: dict, stream: bool):
        # 风控冷却是账号级硬约束：任何调用路径都不得绕过（包括绕过池子直连适配器）。
        # 之前只有 health()/上层可达性判定会看冷却，chat() 本身不拦，属于纵深防御缺口。
        if self.guard.in_cooldown():
            raise UpstreamError(
                RISK_COOLDOWN,
                "网页端风控冷却中，剩余 %ds（%s）"
                % (self.guard.cooldown_remaining(), self.guard.reason))
        model = (body.get("model") or "deepseek-chat").strip()
        messages = body.get("messages") or []
        tools = body.get("tools") or []
        tool_choice = body.get("tool_choice", "auto")
        want_stream = bool(body.get("stream"))
        thinking, search = self._model_flags(model)

        # 请求前预算
        messages, _ = trim_messages(messages)
        prompt, _, _ = fit_prompt_to_budget(
            messages, tools=tools, tool_choice=tool_choice,
            budget=self.guard.prompt_budget)

        t0 = time.time()
        has_image = _has_image_input(messages)
        ref_file_ids = []

        def upload_images():
            images, img_errors = _extract_images(messages)
            if not images:
                raise RuntimeError(f"请求含图片但均无法获取: {img_errors}")
            fids = []
            for filename, mime, data in images:
                self.guard.wait_turn(with_image=True)
                fids.append(self.client.upload_file(filename, mime, data))
            log.info(f"已上传 {len(fids)} 张图片到网页端会话: {fids}")
            ref_file_ids.extend(fids)

        strict_hint = (
            "\n\n**重要提醒：上一轮你把工具调用写错了。这一次必须严格按格式输出，"
            f"第一个非空白字符就是 {TOOL_CALL_START}，JSON 用双引号，参数用对象不是字符串，"
            f"输出 {TOOL_CALL_END} 后立即停止，不要任何解释文字。**\n"
        )

        def request_once(extra_hint="", use_prompt=None):
            self.guard.wait_turn(with_image=False)
            sid = self.client.create_session()
            actual_prompt = use_prompt if use_prompt is not None else prompt
            resp = self.client.completion(actual_prompt + extra_hint, sid, thinking=thinking,
                                          search=search, ref_file_ids=ref_file_ids)
            parts = {"think": [], "content": []}
            state = {"fragments": [], "emit": lambda k, t: parts[k].append(t)}
            parse_sse_stream(resp, state)
            resp.close()
            content = "".join(parts["content"])
            content = clean_control_tokens(content)
            parts["content"] = [content] if content else []
            calls = []
            if tools:
                content, calls = parse_tool_calls(content, tools=tools)
            return parts, content, calls

        try:
            if has_image:
                self.guard.wait_turn(with_image=True)  # 图片上传前的闸
                upload_images()
            parts, content, calls = request_once()
            # 第三层：工具调用格式异常 -> 加强提示词重试一次
            if tools and not calls and looks_like_tool_attempt("".join(parts["content"])):
                log.warning("工具调用格式异常，加强提示词自动重试一次")
                parts, content, calls = request_once(strict_hint)
            # 第四层：空内容 -> web 内精简短历史重试一次
            if not content and not calls:
                log.warning(f"网页端返回空内容（prompt 约 {estimate_tokens(prompt)} tokens），"
                            f"web 内精简历史重试一次")
                retry_prompt, dropped = build_retry_prompt(
                    messages, tools=tools, tool_choice=tool_choice)
                parts, content, calls = request_once("", retry_prompt)
                if not content and not calls:
                    raise RuntimeError(
                        f"web_empty_response: 网页端连续两次返回空内容"
                        f"（已精简 {dropped} 条历史），请缩短上下文或新建会话")
        except Exception as e:
            self._classify_or_raise(e, model, t0)
            raise

        pt = estimate_tokens(prompt)
        ct = sum(estimate_tokens(t) for t in parts["content"])
        rt = sum(estimate_tokens(t) for t in parts["think"])
        usage = {"prompt_tokens": pt, "completion_tokens": ct + rt,
                 "completion_tokens_details": {"reasoning_tokens": rt}}
        created = int(time.time())
        cid = "chatcmpl-" + uuid.uuid4().hex[:16]

        if want_stream:
            def gen():
                def sse(obj):
                    return "data: %s\n\n" % json.dumps(obj, ensure_ascii=False)

                init = {
                    "id": cid, "object": "chat.completion.chunk",
                    "created": created, "model": model,
                    "choices": [{"index": 0, "delta": {"role": "assistant"},
                                 "finish_reason": None}],
                }
                yield sse(init)
                reasoning = "".join(parts["think"])
                body_text = "".join(parts["content"])
                if calls:
                    if body_text:
                        yield sse({
                            "id": cid, "object": "chat.completion.chunk",
                            "created": created, "model": model,
                            "choices": [{"index": 0, "delta": {"content": body_text},
                                         "finish_reason": None}],
                        })
                    tool_delta = [{
                        "index": i, "id": c["id"], "type": "function",
                        "function": c["function"],
                    } for i, c in enumerate(calls)]
                    yield sse({
                        "id": cid, "object": "chat.completion.chunk",
                        "created": created, "model": model,
                        "choices": [{"index": 0, "delta": {"tool_calls": tool_delta},
                                     "finish_reason": None}],
                    })
                    finish_reason = "tool_calls"
                else:
                    if reasoning:
                        yield sse({
                            "id": cid, "object": "chat.completion.chunk",
                            "created": created, "model": model,
                            "choices": [{"index": 0, "delta": {"reasoning_content": reasoning},
                                         "finish_reason": None}],
                        })
                    if body_text:
                        yield sse({
                            "id": cid, "object": "chat.completion.chunk",
                            "created": created, "model": model,
                            "choices": [{"index": 0, "delta": {"content": body_text},
                                         "finish_reason": None}],
                        })
                    finish_reason = "stop"
                final = {
                    "id": cid, "object": "chat.completion.chunk",
                    "created": created, "model": model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": finish_reason}],
                    "usage": {
                        "prompt_tokens": pt,
                        "completion_tokens": ct + rt,
                        "total_tokens": pt + ct + rt,
                    },
                }
                yield sse(final)
                yield "data: [DONE]\n\n"

            return gen(), model, usage

        reasoning = "".join(parts["think"])
        message = {
            "role": "assistant",
            "content": content if content else None,
            "reasoning_content": reasoning,
        }
        if calls:
            message["tool_calls"] = calls
        data = {
            "id": cid, "object": "chat.completion", "created": created,
            "model": model,
            "choices": [{
                "index": 0, "message": message,
                "finish_reason": "tool_calls" if calls else "stop",
            }],
            "usage": usage,
        }
        return data, model, usage

    def _classify_or_raise(self, e, model, t0):
        """把通道内异常转成 UpstreamError 分类（供池子决策）。"""
        s = str(e)
        # 预算超限：通道需要降温，切其它通道且记熔断（该通道预算恢复是时间问题）
        if s.startswith("web_budget_exceeded:"):
            raise UpstreamError(RISK_COOLDOWN, s)
        # 空响应（重试后）：可切下一通道，但不熔断
        if s.startswith("web_empty_response:"):
            raise UpstreamError(SOFT_ERROR, s, status=502)
        cd = _risk_cooldown(e)
        is_risk = cd is not None
        is_unreach = _is_unreachable(e)
        if is_risk:
            self.guard.mark_risk(s, cooldown=cd)
            raise UpstreamError(RISK_COOLDOWN, "%s（命中风控，冷却 %ds）" % (s, cd))
        if is_unreach:
            raise UpstreamError(UPSTREAM_UNAVAILABLE, s)
        # 其余软失败（工具格式重试后仍失败等）
        raise UpstreamError(SOFT_ERROR, s)
