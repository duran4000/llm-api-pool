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
  - 用 agent="build" / variant="none"，并给 serve 注入环境变量
    `ZL_PERMISSION='{"edit":"allow","bash":"allow","*":"allow"}'` 自动批准权限。
    旧版用 ask 是因为 build 在无人值守的 serve 里发起工具权限请求后无人批准，会挂到
    90s 超时。**关键坑**：早期用 `--settings '{"permission":{"*":"allow"}}'` 只放行
    bash/read，write/edit 仍全部卡在 running（2026-12-14 统计 44 次 write 无一完成）；
    zl 内部把 write/edit/patch 统一映射到 `permission.edit`，且只有 ZL_PERMISSION
    覆盖层真正生效。改后实测 write 3.6~7s 完成并落盘。局限：Kilo 在自己环境执行
    工具，客户端只拿到最终文本而非 tool_calls。
  - 把 OpenAI 请求体转换为 Kilo message parts，响应再转回 OpenAI 格式；
  - 流式：Kilo 的 ?stream=true 实际仍一次性返回完整 JSON，这里自行切成 OpenAI SSE 分片；
  - POST /session/{id}/message 是长轮询，单独用 long_task_timeout（默认 24h）等待，
    避免用通道级 timeout 把仍在执行的 agent 误判为失败；客户端断开仍走 /abort。

重要口径：Kilo 的 info.tokens.input 是「本轮新增输入」，而 breakdown 里的 system/rules/
skills/tools 与 cache.read 是 agent 框架开销（每轮固定 ~2 万），不是模型调用的真实成本。
本适配器回吐 prompt_tokens=info.tokens.input、completion_tokens=info.tokens.output，
不把 agent 框架缓存计入中转的 token 统计。

依赖：仅 Python 标准库。
"""
import base64
import json
import logging
import os
import re
import secrets
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request

from base import (Adapter, UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED,
                  upstream_error_text)
from zhanlu_kilo_sessions import ACTIVE_SESSIONS, fingerprint, describe_request

log = logging.getLogger("pool.zhanlu_kilo")

# 默认暴露的模型表。key = 对外模型名（裸名，由资源池追加 @通道），value = Kilo 的 modelID。
# modelID 与 `zl models` 输出一致（providerID=zhanlu）。
# zl serve 是无人值守的 HTTP 接口：build agent 发起工具权限请求时没有 UI 可批准，
# 会一直挂到客户端超时。启动 serve 时通过 ZL_PERMISSION 环境变量自动批准。
# 2026-12-14 实测结论（推翻早期用 --settings 的方案）：
#   - `--settings '{"permission":{"*":"allow"}}'` 只放行 bash/read，write/edit 全部
#     卡在 running（44 次 write 无一完成）；
#   - zl 源码里 write/edit/patch 统一映射到 permission.edit，且 ZL_PERMISSION 是打包时
#     唯一保证生效的 permission 覆盖层（合并优先级最高）；
#   - 改用 ZL_PERMISSION='{"edit":"allow",...}' 后 write 3.6~7s 完成并真实落盘。
# 注意：这是"全部批准"，包括写文件和执行命令，模型误判时可能执行破坏性操作。
AUTO_APPROVE_PERMISSION = '{"edit":"allow","bash":"allow","*":"allow"}'

# POST /session/{id}/message 是长轮询：agent 跑多久它就挂多久，期间上游一个字节都不回。
# 普通通道级 timeout（600s）只适合建连/短请求；用它当 message 的读超时，会把仍在
# 正常执行的 Kilo 任务误判成失败（实测 600s 报超时后 part 表仍持续写到 1500s）。
# 这里给"等最终结果"单独设一个极长的 zhanlu 专属超时，其他 zhanlu 端点仍用 timeout。
DEFAULT_LONG_TASK_TIMEOUT = 86400.0  # 24h；可用配置 long_task_timeout 覆盖

# Trae 云端对「长时间无有效 SSE data 帧」的 round 有 ~300s 看门狗（实测两次重放
# 分别在首帧后 300.7s / 301.2s）。: ping 是 SSE 注释帧，只重置 socket 读超时，
# 不被当成有效事件。静默超过该秒数后由 routes 推一帧带进度标记的有效 data:
# 帧，持续重置看门狗；0 表示关闭。默认 60s 远小于 300s。
DEFAULT_SILENT_KEEPALIVE_SEC = 60.0

# 打字机（本地伪造逐字节奏）：Kilo 的 /message 一次性返回完整 JSON，上游没有
# token 级流；part 表只有事件级增量。把最终结果切成小 delta、按固定间隔 flush，
# 只改本地帧节奏，不改内容、不改 token 统计、不产生额外上游请求。
# cps = 每秒字数（0 关闭），frame_sec = 每帧间隔（routes 里据此 await sleep）。
# 长答案按 TYPEWRITER_MAX_SEC 自动加速，避免任务结束后再拖几十秒播完。
DEFAULT_TYPEWRITER_CPS = 45.0
TYPEWRITER_FRAME_SEC = 0.05
TYPEWRITER_MAX_SEC = 12.0

DEFAULT_MODELS = {
    "deepseek-v4.1-flash": "moma/deepseek-v4.1-flash",
    "deepseek-latest-flash": "moma/deepseek-latest-flash",
    "glm-5.3": "moma/glm-5.3",
    "glm-5.3-flash": "moma/glm-5.3-flash",
    "qwen3.6-35b-a3b": "moma/qwen3.6-35b-a3b",
}

# 官方窗口从 zl serve /provider 的 limit.context 读；元数据不可用时报 0（前端显示 "-"),
# 不再用「与 MobileWork MOMA 系列一致」的手写 196608 冒充实测值。
_CONTEXT_DEFAULT = 0

# Kilo 的 build agent 在「新建的空 session」里遇到孤立的续接指令（继续/重试/
# continue 等）会陷入等待循环、永不返回（2026-12-14 实测稳定复现：单独发
# "继续" 100% 卡到超时）。Trae 的「继续 / 重试」按钮正是发这类短指令。
# 规避：给续接型末条消息补一段说明，明确上下文已在消息内，别去找历史会话。
# 只匹配「续接词 + 无实质任务内容」的短指令；带具体宾语的正常请求
# （如“继续下面的翻译：xxx”“重新写一封邮件”）不在此列，避免误伤。
_FOLLOWUP_RE = re.compile(
    r"^\s*(?:请\s*)?(?:"
    r"继续(?:执行|做|处理|任务|吧)?|"
    r"重试(?:一次|一下|吧)?|"
    r"接着(?:做|来|执行|吧)?(?:上一次|刚才|之前|之前的)?(?:的)?(?:任务|工作|步骤)?|"
    r"重新(?:执行|来|做|试)(?:一次|一下|吧)?|"
    r"再次(?:执行|来|做|试)?|"
    r"continue|retry|redo|go\s*on|carry\s*on|try\s*again"
    r")\s*[。.!！!?？~～,，]*\s*$",
    re.I)
_FOLLOWUP_PREFIX = (
    "[请求说明] 这是一个独立请求，所需的全部上下文都已包含在下面的消息中，"
    "请直接根据下面的内容作答，不要查找、等待或延续任何历史会话。\n\n")

# Kilo 独立 chat 接口不适合整段回放 agent 会话：过多的空 assistant 壳 +
# tool 轮次会让上游卡死。保留首条与最近若干轮，控制 parts 规模。
_MAX_HISTORY_TURNS = 16


def _diag_message(client_model, messages, parts, agent=""):
    """记录每条 zhanlu 请求的消息结构元数据到 zhanlu_diag.jsonl，排障用。

    只记角色、字符数、末条文本前 120 字、是否命中续接前缀——不记完整正文，
    避免把用户对话内容落盘。定位「Trae 重试卡死」这类问题需要真实请求形态。
    """
    try:
        root = os.environ.get("APPDATA") or os.path.expanduser("~")
        d = os.path.join(root, "llm-api-pool", "logs")
        os.makedirs(d, exist_ok=True)
        msgs = messages or []
        shapes = []
        for m in msgs if isinstance(msgs, list) else []:
            if not isinstance(m, dict):
                continue
            c = m.get("content")
            if isinstance(c, list):
                c = "\n".join(str(x.get("text", "")) for x in c
                              if isinstance(x, dict) and x.get("type") == "text")
            shapes.append({"role": m.get("role"), "len": len(str(c or ""))})
        last = ""
        if msgs and isinstance(msgs[-1], dict):
            c = msgs[-1].get("content")
            if isinstance(c, list):
                c = "\n".join(str(x.get("text", "")) for x in c
                              if isinstance(x, dict) and x.get("type") == "text")
            last = str(c or "")[:120]
        joined = "".join(str(p.get("text", "")) for p in parts if isinstance(p, dict))
        rec = {
            "ts": time.time(),
            "time": time.strftime("%H:%M:%S"),
            "model": str(client_model)[:80],
            "n_msg": len(shapes),
            "roles": [s["role"] for s in shapes],
            "lens": [s["len"] for s in shapes],
            "last_head": last,
            "followup": "请求说明" in joined,
            "agent": agent,
            "n_part": len(parts) if isinstance(parts, list) else 0,
        }
        with open(os.path.join(d, "zhanlu_diag.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass  # 诊断日志绝不阻断主流程


# Windows Job Object：自起的 zl.exe 必须随服务进程一起退出。
# atexit 在 TerminateProcess / taskkill /F 下不会执行，历史上每次服务重启都漏一个
# zl.exe（曾累积 18 个占 10GB）。把子进程放进带 KILL_ON_JOB_CLOSE 的 job，
# 服务进程结束（含被强杀、崩溃）时句柄关闭，OS 自动回收整个进程树。
_JOB_KILL_ON_CLOSE = 0x2000
_JOB_EXT_LIMIT_INFO = 9

if os.name == "nt":
    import ctypes
    from ctypes import wintypes

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = [(n, ctypes.c_ulonglong) for n in (
            "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
            "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

    class _JOB_BASIC_LIMIT(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", ctypes.c_longlong),
            ("PerJobUserTimeLimit", ctypes.c_longlong),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_void_p),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class _JOB_EXT_LIMIT(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", _JOB_BASIC_LIMIT),
            ("IoInfo", _IO_COUNTERS),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]


class ZhanluKiloAdapter(Adapter):
    kind = "zhanlu_kilo"

    def __init__(self, cid, name, priority, zl_path=None, model_table=None,
                 timeout=90.0, agent="ask", variant="none",
                 startup_timeout=40.0, workdir=None,
                 long_task_timeout=DEFAULT_LONG_TASK_TIMEOUT,
                 auto_abort_stale=True, dedupe_replay=True,
                 silent_keepalive_sec=DEFAULT_SILENT_KEEPALIVE_SEC,
                 progress_as_content=False,
                 typewriter_cps=DEFAULT_TYPEWRITER_CPS):
        super().__init__(cid, name, priority, timeout=timeout)
        self.long_task_timeout = float(long_task_timeout)
        # 「停止后继续」时自动清理同一对话的旧任务；关掉即恢复为纯被动等断开。
        self.auto_abort_stale = bool(auto_abort_stale)
        # Trae 云端对静默 round 会原样重放请求；关掉即允许每次重放新建会话。
        self.dedupe_replay = bool(dedupe_replay)
        # 静默期有效 data 帧间隔（秒）；0 表示关闭，只发 : ping 注释帧。
        self.silent_keepalive_sec = float(silent_keepalive_sec)
        # 进度是否双路推送（reasoning_content + content）。2026-12-15 起 Trae
        # 认了推理模型名，reasoning_content 会被渲染成可折叠思考块，正文那份
        # 就成了重复；默认关，配置 progress_as_content=true 可热重载切回。
        self.progress_as_content = bool(progress_as_content)
        # 打字机速率（字/秒，0 关闭）与每帧间隔；routes 从实例上读取，热重载即生效。
        self.typewriter_cps = float(typewriter_cps)
        self.typewriter_frame_sec = TYPEWRITER_FRAME_SEC
        self.zl_path = os.path.expandvars(os.path.expanduser(zl_path or ""))
        self.model_table = dict(model_table or DEFAULT_MODELS)
        self.agent = agent
        self.variant = variant
        self.startup_timeout = float(startup_timeout)
        self.workdir = os.path.expandvars(os.path.expanduser(workdir or "")) if workdir else None
        self._proc = None
        self._port = None
        self._password = None
        self._auth = None
        self._lock = threading.Lock()
        # zl serve GET /provider 的官方模型元数据（limit.context /
        # capabilities.input.*），一次拉取后进程内缓存；不是手写推测值。
        self._meta_lock = threading.Lock()
        self._meta = None
        self._meta_ts = 0.0
        # 元数据刷新单独一把锁：网络 I/O 绝不持 _meta_lock，避免 /healthz
        # 调 list_models() 时被 20s 的 /provider 卡住（托盘判「已停止」自愈重启）。
        self._meta_refresh_lock = threading.Lock()
        self._meta_refreshing = False
        self._last_start_error = ""
        self._job = None  # Windows Job Object 句柄；KILL_ON_JOB_CLOSE 兜底回收
        # 正常退出时主动回收；被强杀/崩溃时靠 Job Object 由 OS 回收。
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
        # 关闭 job 句柄：Trae/WorkBuddy 正常退出时也触发 KILL_ON_JOB_CLOSE；
        # 服务进程被强杀则由 OS 在句柄关闭时自动回收，无需这里介入。
        job = getattr(self, "_job", None)
        if job and os.name == "nt":
            try:
                ctypes.windll.kernel32.CloseHandle(job)
            except Exception:
                pass
            self._job = None
        # 清引用：close()/__del__ 可重复调用，且不再钉住已终止的 Popen 对象。
        self._proc, self._port, self._password, self._auth = None, None, None, None

    def close(self):
        """显式释放本实例名下资源（配置热重载换池时调用）。

        __init__ 里 `atexit.register(self._cleanup)` 会强引用本实例，导致
        __del__ 永不触发、_cleanup 只在进程退出时跑。热重载整池重建后旧
        adapter 及其懒启动的 zl.exe serve 因此一直活着（实测一次服务期内
        9 次热重载累积 6~7 个）。这里主动回收并注销 atexit 回调，让对象
        可被 GC；Job Object 仍是服务被强杀时的兜底。可重复调用。
        """
        try:
            self._cleanup()
        finally:
            try:
                import atexit
                atexit.unregister(self._cleanup)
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
            agent=ch.get("agent", "ask"),
            variant=ch.get("variant", "none"),
            startup_timeout=float(ch.get("startup_timeout", 40)),
            workdir=ch.get("workdir", ""),
            long_task_timeout=float(ch.get("long_task_timeout", DEFAULT_LONG_TASK_TIMEOUT)),
            auto_abort_stale=ch.get("auto_abort_stale", True),
            dedupe_replay=ch.get("dedupe_replay", True),
            silent_keepalive_sec=float(ch.get(
                "silent_keepalive_sec", DEFAULT_SILENT_KEEPALIVE_SEC)),
            progress_as_content=ch.get("progress_as_content", False),
            typewriter_cps=float(ch.get("typewriter_cps", DEFAULT_TYPEWRITER_CPS)),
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

    def _discard_server(self):
        """丢弃当前 zl.exe：必须真终止，只清引用会在服务存活期泄漏子进程。

        历史上 401/连接失败仅把 _proc/_port/_auth 置空，旧 zl.exe 继续存活；
        下次请求再起一个新的，服务不重启就一直累积（实测遗留 3 个）。
        Job Object 只兜底服务进程退出，运行期仍需主动回收。
        """
        proc = self._proc
        self._proc, self._port, self._password, self._auth = None, None, None, None
        if proc is not None:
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

    def _ensure_job(self):
        """建带 KILL_ON_JOB_CLOSE 的 job；失败返回 None（降级为 atexit 回收）。"""
        if os.name != "nt" or self._job is not None:
            return self._job
        try:
            k32 = ctypes.windll.kernel32
            k32.CreateJobObjectW.restype = wintypes.HANDLE
            h = k32.CreateJobObjectW(None, None)
            if not h or h == ctypes.c_void_p(-1).value:
                return None
            k32.SetInformationJobObject.argtypes = [
                wintypes.HANDLE, wintypes.DWORD, ctypes.c_void_p, wintypes.DWORD]
            info = _JOB_EXT_LIMIT()
            info.BasicLimitInformation.LimitFlags = _JOB_KILL_ON_CLOSE
            if not k32.SetInformationJobObject(
                    h, _JOB_EXT_LIMIT_INFO, ctypes.byref(info), ctypes.sizeof(info)):
                k32.CloseHandle(h)
                return None
            self._job = h
        except Exception:
            self._job = None
        return self._job

    def _assign_job(self, proc):
        """把 zl.exe 放进 job；失败不影响主流程，仅记错误供排查。"""
        job = self._ensure_job()
        if not job:
            return
        try:
            k32 = ctypes.windll.kernel32
            k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
            if not k32.AssignProcessToJobObject(job, int(proc._handle)):
                self._last_start_error = "zl.exe 未能加入 Job Object"
        except Exception as exc:
            self._last_start_error = "Job Object 分配异常：%r" % exc

    def _ensure_server(self):
        """懒启动 zl serve；返回 (base_url, auth_header)。并发安全。"""
        with self._lock:
            if self._proc_alive() and self._port:
                return self._base(), self._auth
            self._start_server()
            return self._base(), self._auth

    def _base(self):
        return "http://127.0.0.1:%d" % self._port

    def abort_session(self, sid):
        """中止一个正在执行的 session（客户端提前断开时调用）。

        对应 Kilo/opencode 的 POST /session/{id}/abort：会中断该会话的 agent
        循环与在途工具调用。复用当前 serve 的 base/auth，不重新起服务。

        独立短超时（5s，而非主链路的 600s）：finally 里同步调用，不能让 abort
        卡住事件循环。异常一律吞掉——abort 只是尽力回收，绝不影响主链路/统计。
        不调用 _discard_server：鉴权/超时可能是瞬时问题，误杀 serve 会连累
        后续正常请求；serve 失效由正常请求的 _request 路径自行处理。
        """
        if not sid:
            log.warning("abort skipped: empty sid")
            return False
        log.info("abort begin: sid=%s", sid)
        try:
            base, auth = self._ensure_server()
            req = urllib.request.Request(
                base + "/session/%s/abort" % sid,
                data=b"{}",
                headers={"Authorization": auth, "Accept": "application/json",
                         "Content-Type": "application/json"},
                method="POST")
            raw = urllib.request.urlopen(req, timeout=5).read()
            log.info("abort ok: sid=%s resp=%s", sid,
                     raw[:120].decode("utf-8", "replace"))
            return True
        except Exception as exc:
            log.warning("abort failed: sid=%s err=%r", sid, exc)
            return False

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
        # 关键：用 ZL_PERMISSION 覆盖层批准工具。--settings 的 permission 通配
        # 不足以放行 write/edit（它们映射到 permission.edit），见文件头注释。
        env["ZL_PERMISSION"] = AUTO_APPROVE_PERMISSION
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
        self._assign_job(proc)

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

    def _request(self, method, path, payload=None, auth=None, base=None, timeout=None):
        if auth is None or base is None:
            base, auth = self._ensure_server()
        data = None
        headers = {"Authorization": auth, "Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
        try:
            # timeout=None 时沿用通道级 timeout；长任务 POST 会显式传 long_task_timeout。
            resp = urllib.request.urlopen(
                req, timeout=self.timeout if timeout is None else timeout)
            raw = resp.read()
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")
            except Exception:
                pass
            if exc.code in (401, 403):
                # 可能是旧进程换了密码，丢弃后下次重建
                self._discard_server()
                raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                    "Zhanlu serve 鉴权失败 HTTP %s：%s"
                                    % (exc.code, upstream_error_text(detail, 300)),
                                    status=exc.code)
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "Zhanlu serve 返回 HTTP %s：%s"
                                % (exc.code, upstream_error_text(detail, 300)),
                                status=exc.code)
        except urllib.error.URLError as exc:
            self._discard_server()
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "无法连接 Zhanlu serve：%r" % exc.reason)
        except (TimeoutError, socket.timeout) as exc:
            # 上游超时是瞬态故障：可切换，但不计入熔断（否则一次卡死
            # 会让整条 zhanlu 通道冷却 300s，连累后续正常请求）。
            raise UpstreamError(UPSTREAM_UNAVAILABLE, "Zhanlu serve 超时：%r" % exc,
                                no_breaker=True)
        try:
            return json.loads(raw.decode("utf-8", "replace"))
        except ValueError:
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "Zhanlu serve 返回非 JSON：%s"
                                % raw[:200].decode("utf-8", "replace"))

    def _new_session(self, base, auth):
        return self._request("POST", "/session", {}, auth=auth, base=base)

    # ---------------------------------------------------------------- 模型

    def discovered_models(self, fetch=False):
        """官方 /provider 元数据里的模型 {短名: modelID}（含静态表之外的新模型）。

        fetch=False 只读已缓存元数据：supports_model / _resolve 这类只读判断
        不能为了发现模型去懒启动 zl serve（disabled 通道被探查时会拉起进程）。
        新模型列表由 list_models()/探测接口先调 provider_meta() 落缓存后再取。
        """
        meta = (self.provider_meta() if fetch else self._meta) or {}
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

    def full_model_table(self, fetch=False):
        """配置 model_table ∪ 官方元数据发现的新模型（配置表优先，顺序稳定）。"""
        out = dict(self.model_table)
        for short, mid in (self.discovered_models(fetch=fetch) or {}).items():
            out.setdefault(short, mid)
        return out

    def _resolve(self, client_model):
        key = (client_model or "").strip()
        table = self.full_model_table(fetch=False)
        if key in table:
            return key, table[key]
        # 允许直接用 modelID（moma/xxx）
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
            base, auth = self._ensure_server()
            raw = self._request("GET", "/provider", auth=auth,
                                base=base, timeout=20)
            rows = (raw.get("all") or []) if isinstance(raw, dict) else []
            for p in rows:
                if not isinstance(p, dict) or p.get("id") != "zhanlu":
                    continue
                for mid, info in (p.get("models") or {}).items():
                    if not isinstance(info, dict):
                        continue
                    caps = info.get("capabilities") or {}
                    inp = caps.get("input") or {}
                    limit = info.get("limit") or {}
                    out[mid] = {
                        "context": int(limit.get("context") or 0) or None,
                        "output": int(limit.get("output") or 0) or None,
                        "input": {k: bool(inp.get(k))
                                  for k in ("text", "image", "audio", "video", "pdf")},
                        "attachment": bool(caps.get("attachment")),
                        "variants": sorted((info.get("variants") or {}).keys()),
                    }
                break
            log.info("zl /provider meta: %d models", len(out))
        except Exception as exc:  # noqa: BLE001 - 元数据不可用不能挡住主流程
            log.warning("zl /provider meta failed: %r", exc)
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
        """从 zl serve GET /provider 读官方模型元数据，按 modelID 索引。

        /provider 是 zl CLI 自带的权威端点（约 9MB，含 331 个 provider），
        其中 provider `zhanlu` 的 models 给出 limit.context 与
        capabilities.input.{text,image,audio,video,pdf}。用来替代手写的
        _CONTEXT_DEFAULT 和「发极小请求猜能力」的假阴性探测。
        失败返回 {}，绝不阻断正常请求；空结果只缓存 60s 便于自愈。

        async_refresh=True（/healthz→list_models 用）：缓存过期时立即返回旧
        缓存/{}，另起守护线程刷新，绝不阻塞调用方。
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

    def list_models(self):
        now = 1795659844
        meta = self.provider_meta(async_refresh=True)
        table = self.full_model_table(fetch=False)
        return [
            {"id": short, "object": "model", "created": now,
             "owned_by": "zhanlu", "description": "Zhanlu 本地 CLI（" + mid + "）",
             "context_length": (meta.get(mid) or {}).get("context") or _CONTEXT_DEFAULT}
            for short, mid in table.items()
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

    # 实时进度走 content 通道时的包裹标记（与 routes.PROGRESS_MARK_* 一致）。
    # Trae 把进度当正文回传历史，这里必须剥离，否则上万字进度挤掉真实指令、
    # 让 Kilo 误以为自己上轮输出了一堆执行日志，污染后续推理。
    _PROGRESS_MARK_BEGIN = "<!--zl-progress-->"
    _PROGRESS_MARK_END = "<!--/zl-progress-->"

    @classmethod
    def _strip_progress(cls, text):
        """剥离 assistant content 里被标记包裹的实时进度，只保留真实正文。"""
        s = str(text or "")
        begin, end = cls._PROGRESS_MARK_BEGIN, cls._PROGRESS_MARK_END
        while begin in s:
            i = s.find(begin)
            j = s.find(end, i + len(begin))
            if j < 0:
                s = s[:i]  # 未闭合（客户端截断）→ 丢弃标记后的全部
                break
            s = s[:i] + s[j + len(end):]
        return s

    @staticmethod
    def _file_parts(content):
        """OpenAI 多模态部件 -> Kilo file parts。

        官方客户端往 zhanlu.db 里写过的真实结构是
        {"type":"file","mime":"image/jpeg","filename":"x.jpg",
         "url":"data:image/jpeg;base64,..."}，说明 zl/Kilo 支持 data URI 附件。
        过去这里只挑 text 部件，图片被静默丢弃，导致能力探测必然假阴性。
        """
        out = []
        for x in content or []:
            if not isinstance(x, dict):
                continue
            typ = x.get("type")
            if typ == "image_url":
                iu = x.get("image_url")
                url = str((iu.get("url") if isinstance(iu, dict) else iu) or "")
                if not url:
                    continue
                mime, ext = "image/png", "png"
                m = re.match(r"data:([^;,]+)[;,]", url)
                if m:
                    mime = m.group(1)
                    ext = mime.split("/", 1)[-1].replace("jpeg", "jpg")[:8]
                else:
                    low = url.lower().split("?", 1)[0]
                    for e, mm in (("jpg", "image/jpeg"), ("jpeg", "image/jpeg"),
                                  ("webp", "image/webp"), ("gif", "image/gif")):
                        if low.endswith("." + e):
                            mime, ext = mm, "jpg" if e == "jpeg" else e
                            break
                out.append({"type": "file", "mime": mime,
                            "filename": "image." + ext, "url": url})
            elif typ == "input_audio":
                a = x.get("input_audio") or {}
                data = str(a.get("data") or "")
                if not data:
                    continue
                fmt = str(a.get("format") or "wav").lower()
                mime = "audio/" + ("mpeg" if fmt == "mp3" else fmt)
                url = data if data.startswith("data:") else (
                    "data:%s;base64,%s" % (mime, data))
                out.append({"type": "file", "mime": mime,
                            "filename": "audio." + fmt, "url": url})
        return out

    @staticmethod
    def _messages_to_parts(messages):
        """OpenAI messages -> Kilo parts（文本 + 末轮附件）。system 合并到首条 user 文本前。"""
        system_texts = []
        turns = []
        last_user_files = []
        for m in messages or []:
            role = (m.get("role") or "").strip()
            content = m.get("content")
            if isinstance(content, list):
                if role == "user":
                    # 只表达最后一轮 user 的附件：Kilo 的 parts 属于同一条消息，
                    # 历史轮次的多模态无法逐轮还原，末轮才是实际控制面。
                    last_user_files = ZhanluKiloAdapter._file_parts(content)
                content = "\n".join(
                    str(x.get("text", "")) for x in content
                    if isinstance(x, dict) and x.get("type") == "text"
                )
            text = "" if content is None else str(content)
            # assistant 正文里的实时进度标记段必须剥离，避免污染 Kilo 上下文。
            if role == "assistant":
                text = ZhanluKiloAdapter._strip_progress(text)
            if role == "system":
                if text:
                    system_texts.append(text)
                continue
            if role not in ("user", "assistant"):
                continue
            # 丢弃只有 tool_calls 的空 assistant 壳。Trae agent 回放的历史里
            # 这类 assistant 的 content 是 "[]"/空，转成 text 只会变成几十个
            # 空 part，语义断裂且会让 Kilo 卡死（对照：完整 95 条请求卡 90s，
            # 同样字符数只留 3 条正常）。
            if role == "assistant" and text.strip() in ("", "[]", "{}"):
                continue
            turns.append((role, text))
        if not turns:
            turns.append(("user", ""))
        # 限制历史轮数：Kilo 独立 chat 接口不适合塞完整 agent 会话。
        # 保留首条（带 system）+ 最近若干轮，避免超长历史拖垮上游。
        if len(turns) > _MAX_HISTORY_TURNS:
            turns = [turns[0]] + turns[-(_MAX_HISTORY_TURNS - 1):]
        # 在 system 合并前先判定末条 user 是否为续接空指令（合并会改写文本）
        followup_tail = (turns[-1][0] == "user"
                         and bool(_FOLLOWUP_RE.match(turns[-1][1].strip())))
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
        # 续接型末条消息（Trae「继续/重试」）补说明，规避 Kilo 空 session 卡死。
        # 用合并前记录的标志，避免 system 拼接后匹配不到；只影响这类短指令。
        if parts and followup_tail:
            parts[-1]["text"] = _FOLLOWUP_PREFIX + parts[-1]["text"]
        # 附件与末轮文本同属一条 Kilo message，放在最后，不影响上面的续接判定。
        parts.extend(last_user_files)
        return parts

    @staticmethod
    def _extract_text(data):
        chunks = []
        for p in (data.get("parts") or []):
            if p.get("type") == "text" and p.get("text"):
                chunks.append(str(p["text"]))
        return "".join(chunks)

    @staticmethod
    def _extract_reasoning(data):
        """取 Kilo parts 里的 type=reasoning 文本（思考过程），按出现顺序拼接。

        data 可为单条消息 dict，或 GET /session/{id}/message 返回的消息 list。
        zl.exe 会话库 part 表与该接口的 parts 同源同构：
          {"type":"reasoning","text":"...","time":{...}}
        旧适配器只取 type=text，思考内容被整段丢弃，Trae/Cherry 看不到思考过程。

        关键：POST /session/{id}/message 只返回**最后一条** message（多轮 agent 任务里
        中间每轮的 reasoning 都不在其中），必须走 GET 拿完整历史才能汇总全部思考。
        """
        if isinstance(data, list):
            parts = []
            for msg in data:
                if isinstance(msg, dict):
                    parts.extend(msg.get("parts") or [])
        elif isinstance(data, dict):
            parts = data.get("parts") or []
        else:
            parts = []
        chunks = []
        for p in parts:
            if isinstance(p, dict) and p.get("type") == "reasoning" and p.get("text"):
                chunks.append(str(p["text"]))
        return "".join(chunks)

    def _fetch_reasoning(self, base, auth, sid):
        """GET 完整 session 历史，汇总所有 assistant 轮次的 reasoning。

        多轮 agent 任务里 POST /message 只回最后一条，中间工具的思考全在历史里。
        失败时返回 ""（优雅降级：思考过程缺失不影响正文与主流程）。
        """
        try:
            history = self._request("GET", "/session/%s/message" % sid,
                                    None, auth=auth, base=base)
            return self._extract_reasoning(history)
        except Exception:  # noqa: BLE001 - 诊断增强，绝不影响主链路
            return ""

    @staticmethod
    def _slice_text(text, size=24):
        """按换行切、再按 size 字切片，保证有多次 delta（默认 24，兼容原行为）。"""
        pieces = []
        for line in (text or "").splitlines(keepends=True):
            if len(line) <= size:
                pieces.append(line)
            else:
                for i in range(0, len(line), size):
                    pieces.append(line[i:i + size])
        return pieces or [""]

    @staticmethod
    def _sse_chunks(text, model, reasoning="", typewriter_cps=0,
                    frame_sec=TYPEWRITER_FRAME_SEC):
        """把完整文本切成 OpenAI SSE 分片（按行/句，模拟流式）。

        reasoning 先于正文以 delta.reasoning_content 发出，Trae/Cherry 用它显示
        思考过程；token 口径不变（step-finish 的 reasoning token 不并入 completion）。
        typewriter_cps > 0 时按「每秒字数」细切片：每片约 cps*frame_sec 字，
        routes 每帧 await frame_sec，合起来就是匀速逐字节奏；整段超过
        TYPEWRITER_MAX_SEC 的自动提速，避免任务结束后长时间空转。
        """
        import uuid
        rid = "chatcmpl-" + uuid.uuid4().hex[:12]
        size = 24
        cps = float(typewriter_cps or 0)
        if cps > 0:
            total = len(text or "") + len(reasoning or "")
            cps = max(cps, total / TYPEWRITER_MAX_SEC)
            # 四舍五入而非向下取整：否则长答案帧数偏多，会突破 MAX_SEC 封顶。
            size = max(1, int(cps * frame_sec + 0.5))
        rpieces = ZhanluKiloAdapter._slice_text(reasoning, size) if reasoning else []
        cpieces = ZhanluKiloAdapter._slice_text(text, size)

        def gen():
            def frame(delta, finish=None):
                obj = {
                    "id": rid, "object": "chat.completion.chunk", "created": int(time.time()),
                    "model": model,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                }
                return ("data: " + json.dumps(obj, ensure_ascii=False) + "\n\n").encode("utf-8")

            yield frame({"role": "assistant", "content": ""})
            for p in rpieces:
                yield frame({"reasoning_content": p})
            for p in cpieces:
                yield frame({"content": p})
            yield frame({}, "stop")
            yield b"data: [DONE]\n\n"

        return gen()

    # 等长重放被拒绝时回给客户端的提示文本。必须非空：Trae 把「content 全空 +
    # finish_reason=stop」判为 3003 llm response empty stream，把整条消息标
    # Failed 并反复重试（实测 15:57 / 16:08 各一轮，每次几条 dedup）。非空
    # content 让 round 正常收尾；文本用 zl-progress 标记包裹，下一轮回传历史时
    # 被 _strip_progress 剥离，不污染 Kilo 上下文，也不改变对话指纹。
    _DEDUP_NOTICE = (
        "\n" + _PROGRESS_MARK_BEGIN + "\n\n"
        "[提示] 这是一条重复的自动重试请求，原任务仍在执行，本次已跳过；"
        "不会新建会话，也不会重复消耗 token。\n\n"
        + _PROGRESS_MARK_END + "\n"
    )

    @staticmethod
    def _duplicate_result(stream, model_id):
        """等长重放被拒绝时的「非空终态」响应。

        不新建 session、不调 /message、不 abort 任何已有会话、不产生 token。
        返回带 zl-progress 标记的短提示 + finish_reason=stop：Trae 的 round
        收到非空 content 就不会判 3003 empty stream、不再反复重试；提示文本
        在下一轮回传时被剥离，不进 Kilo 上下文、不改变对话指纹。
        统计口径不变：usage 全 0 且带 _dedup 标记，routes 据此不把提示文本
        估算成 completion token（prompt 仍按原逻辑估算，与历史一致）。
        """
        import uuid
        usage = {"prompt_tokens": 0, "completion_tokens": 0,
                 "total_tokens": 0, "_dedup": True}
        if stream:
            return (ZhanluKiloAdapter._sse_chunks(
                ZhanluKiloAdapter._DEDUP_NOTICE, model_id, ""), model_id, usage)
        return {
            "id": "chatcmpl-" + uuid.uuid4().hex[:12],
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model_id,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": ZhanluKiloAdapter._DEDUP_NOTICE,
                            "reasoning_content": "", "refusal": None},
                "finish_reason": "stop",
            }],
            "usage": usage,
        }, model_id, usage

    # ---------------------------------------------------------------- 核心

    def chat(self, body: dict, stream: bool, on_session=None, origin=None):
        """on_session(sid): 建好 session 后回调，供心跳循环读实时进度（默认 None）。
        origin: 来源进程信息（OriginResolver），仅用于管理页展示活跃会话归属。"""
        client_model = (body.get("model") or "").strip()
        short, model_id = self._resolve(client_model)
        if not model_id:
            raise UpstreamError(
                UPSTREAM_REJECTED,
                "未知模型 %r；可用模型：%s"
                % (client_model, ", ".join(self.full_model_table(fetch=False))),
                status=400)

        base, auth = self._ensure_server()

        # 同一对话「停止后继续」时清理仍在跑的旧任务。Trae 点停止不关 TCP 连接，
        # 服务端感知不到断开，旧 Kilo session 的 agent 循环会一直跑；只能靠下一次
        # 请求的 messages 历史前缀来识别它。严格匹配 + 唯一候选才 abort，绝不做
        # 「全局上一个活跃会话」这种会误杀其他对话的粗暴策略。
        # 顺序：先 abort 旧任务，再新建 session（先结束后继续）。
        fp = fingerprint(body.get("messages"))
        # Trae 云端原样重放：指纹与某个活跃会话逐字相同。只拒绝本次请求，
        # 绝不 abort 已有会话（那会误杀用户手动开的同提示词 b 会话）。
        if self.dedupe_replay:
            dup = ACTIVE_SESSIONS.select_duplicate(fp)
            if dup is not None:
                log.info("replay dedup: req_chars=%d existing_sid=%s age=%.1fs "
                         "(no new session)", len(fp), dup.sid,
                         time.time() - dup.started)
                return self._duplicate_result(stream, model_id)
        else:
            log.debug("replay dedup disabled by config")

        if self.auto_abort_stale:
            victim = ACTIVE_SESSIONS.pick_victim(fp)
            if victim is not None:
                log.info("stale cleanup begin: sid=%s cand_chars=%d",
                         victim.sid, len(victim.fingerprint))
                try:
                    ok = victim.abort(victim.sid)
                    log.info("stale cleanup abort: sid=%s ok=%s", victim.sid, ok)
                except Exception as exc:  # noqa: BLE001 - 清理失败不阻断本次对话
                    log.warning("stale cleanup abort exception: sid=%s err=%r",
                                victim.sid, exc)
                ACTIVE_SESSIONS.discard(victim.sid)
        else:
            log.debug("stale cleanup disabled by config")

        session = self._new_session(base, auth)
        sid = session.get("id") if isinstance(session, dict) else None
        if not sid:
            raise UpstreamError(UPSTREAM_UNAVAILABLE,
                                "创建 Zhanlu session 失败：%s" % str(session)[:200])
        # 登记当前会话：记录建会话时的指纹 + 本适配器的 abort 方法（不同通道的
        # zl serve 端口/口令不同，必须用创建它的 adapter 去 abort）。
        ACTIVE_SESSIONS.register(
            sid, fp, self.abort_session,
            meta=describe_request(body.get("messages"), origin, client_model))
        registered = True
        if on_session:
            try:
                on_session(sid)
            except Exception:  # noqa: BLE001 - 诊断回调，绝不影响主流程
                pass

        try:
            parts = self._messages_to_parts(body.get("messages"))
            _diag_message(client_model, body.get("messages"), parts, self.agent)
            payload = {
                "model": {"providerID": "zhanlu", "modelID": model_id},
                "agent": self.agent,
                "variant": self.variant,
                "parts": parts,
            }
            # 这是唯一的长轮询端点：agent 执行期间上游不回字节，普通 timeout 会误判超时，
            # 但 zl.exe 里的任务仍在跑。用 zhanlu 专属的 24h 等待窗，让它跑到真正收尾，
            # 成功记录与 token 也能按实际结果入账；客户端断开仍走 /abort 真停止。
            result = self._request("POST", "/session/%s/message" % sid, payload,
                                   auth=auth, base=base,
                                   timeout=self.long_task_timeout)
            info = result.get("info") or {}
            text = self._extract_text(result)
            # 多轮 agent 任务里 POST 只回最后一条 message，中间轮次的 reasoning 全在
            # session 历史里。走 GET 汇总完整思考；GET 失败则退回单条 result 的提取。
            reasoning = self._fetch_reasoning(base, auth, sid)
            if not reasoning:
                reasoning = self._extract_reasoning(result)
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
                return (self._sse_chunks(text, source_model, reasoning,
                                         typewriter_cps=self.typewriter_cps,
                                         frame_sec=self.typewriter_frame_sec),
                        source_model, usage)

            import uuid
            return {
                "id": "chatcmpl-" + uuid.uuid4().hex[:12],
                "object": "chat.completion",
                "created": int(time.time()),
                "model": source_model,
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": text,
                                "reasoning_content": reasoning, "refusal": None},
                    "finish_reason": "stop",
                }],
                "usage": usage,
            }, source_model, usage
        finally:
            # 无论正常收尾 / 上游异常 / 被 abort，都注销，避免把已结束会话
            # 留在候选集里造成后续请求误判。
            if registered:
                ACTIVE_SESSIONS.finish(sid)
