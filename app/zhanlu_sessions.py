"""Zhanlu 活跃会话登记与「同一对话旧任务」识别（仅 zhanlu 通道使用）。

背景：Trae 点「停止」不会关闭 SSE 的 TCP 连接（实测连接始终 ESTABLISHED），
服务端感知不到断开，旧 Kilo session 的 agent 循环会一直跑；用户再点「继续」
会新建 session 重放历史，于是新旧任务并行。

方案：在新建 session 前，用「对话指纹」识别仍在跑的旧任务并 abort 它。

指纹 = OpenAI messages 规范化后拼成的**单一文本流**（role + content，\x00 分隔），
判定用「候选文本是当前请求文本的严格前缀」。

为什么按文本前缀而不是消息条数/逐条 hash：2026-12-15 09:03 实测 Trae 的
「继续」**不追加新 message**，而是把 `[Request interrupted by user]` 与
`<user_input>继续</user_input>` 追加回原来那条 user 消息末尾。前后请求都只有
2 条 messages，且第 2 条 hash 已改变；按条数的前缀规则必然 candidates=0。
DB 实证：旧请求首个 text part 37467 字符，续接请求 38281 字符，前者是后者的
完全严格前缀（多出的 814 字符就是中断标记 + 「继续」）。

**安全规则（硬约束，不得放宽）**：
  候选 = 活跃会话中 fingerprint（文本）是本次请求 fingerprint 的「严格前缀」
  （候选字符数必须小于本次请求），且候选字符数 >= MIN_FINGERPRINT_LEN，
  且追加段通过 _is_continuation() 的续接形态判定。
  - 恰好 1 个候选 → 清理它
  - 0 个候选（历史被改写/首条不同/无续接特征）→ 一个都不清理
  - >= 2 个候选（例如 a、b 用完全相同提示词）→ 一个都不清理

为什么必须「严格」而不能允许等长：同一对话的「继续」必然追加内容，所以新请求
一定更长。若允许等长，两个用相同提示词先后发起的独立对话（a 先建、b 后到）
会被 b 误判成 a 的「继续」，从而杀掉 a —— 正是用户明确禁止的误杀。

为什么还要形态判定：规范化流末尾不加分隔符后，「b 的提示词恰好以 a 的提示词
开头」在纯文本层也是前缀。_is_continuation() 要求追加段是「追加了新消息」或
「含 Trae 中断/续接标记」，否则一律不算，堵住这类平级误杀。

宁可漏清（旧任务多跑一会），绝不误杀别的对话。这是用户明确要求的取向。

**等长重放（2026-12-15 实测）**：Trae 云端对长期无有效 SSE 事件的 round 会
按 ~300s 原样重放同一请求（11:22:18 / 11:27:34 / 11:32:50 三条请求
lens=[15053,17097] 逐字相同、chars=32163）。等长指纹不满足 pick_victim 的
「严格前缀」，于是每次重放都新建 session，新旧任务并行跑。
select_duplicate() 专门识别这种情况：**只拒绝本次新请求，绝不 abort 任何
已有会话**，安全约束同上（长度下限、年龄下限、唯一候选、有歧义一律放过）。

线程安全：chat() 在 run_in_threadpool 的线程池里执行，登记表用 Lock 保护。
进程内单例；服务重启后登记表清空（重启本身也会回收旧 zl serve 及其任务）。
"""
import logging
import re
import threading
import time

log = logging.getLogger("pool.zhanlu.sessions")

# 进度标记由中转注入正文，Trae 回传历史时可能带也可能不带；算指纹前剥离，
# 保证同一条 assistant 消息在两轮请求里文本一致。
_PROGRESS_RE = re.compile(
    r"<!--zl-progress-->.*?<!--/zl-progress-->", re.DOTALL)
# 太短的文本（健康探测 "hi"、只有 system 的通用前缀）所有对话都可能共用，
# 不足以判定「同一对话」，不参与候选。单位：字符。
MIN_FINGERPRINT_LEN = 200
# 等长请求只有在已有会话至少活跃这么久之后才可能被判为「自动重放」。
# 用户手动在 a/b 两个会话里用相同提示词通常是短时间内先后发起；实测自动
# 重放间隔 315.8 / 316.3 秒（≈300s 看门狗 + 首帧延迟）。取 120s 是「宁可漏、
# 绝不误拒」的保守值。单位：秒。
DUPLICATE_MIN_AGE_SEC = 120.0
# Trae 点「继续」时追加在原 user 消息末尾的中断标记（实证）。
_INTERRUPT_MARKERS = ("[Request interrupted by user]", "<user_input>")
_ROLES = ("system", "user", "assistant")


def _norm_content(content):
    """把 OpenAI content（str 或 list[text]）规范化成纯文本。"""
    if isinstance(content, list):
        return "\n".join(
            str(x.get("text", "")) for x in content
            if isinstance(x, dict) and x.get("type") == "text")
    return "" if content is None else str(content)


def fingerprint(messages):
    """messages -> 规范化文本流，作为对话指纹（可直接用 startswith 比前缀）。

    只取 role + 规范化 content；assistant 正文剥离实时进度标记。
    tool_calls 等非文本字段不参与（Trae 回放里多为 assistant 空壳）。

    分隔符只出现在消息**之间**，末尾绝不加 \x00：这样「同一条 user 消息末尾
    追加内容」时，旧请求的整个文本仍是新请求的严格前缀。若末尾加终止符，
    旧文本会以下一个字符（\x00）结尾，而新文本在该位置是追加内容，前缀断裂
    —— 这正是 09:03 踩空之后第一版文本指纹仍不匹配的坑。

    代价是「b 的 user 恰好以 a 的 user 为前缀」在纯文本层也会成立，因此
    pick_victim 另加 _is_continuation() 形态判定来排除平级请求。
    """
    out = []
    for m in messages or []:
        if not isinstance(m, dict):
            continue
        role = str(m.get("role") or "").strip()
        if role not in _ROLES:
            continue
        text = _norm_content(m.get("content"))
        if role == "assistant":
            text = _PROGRESS_RE.sub("", text)
        out.append(role + "\x00" + text)
    return "\x00".join(out)


def _is_continuation(cand, cur):
    """候选文本是当前文本严格前缀，且追加段确实是「续接」而非另一个对话。

    两种已实证/已覆盖的形态：
      1. 追加新消息：extra 形如 \x00assistant\x00... 或 \x00user\x00...
      2. Trae 真实「继续」：同一条 user 末尾追加中断标记 + <user_input>
    纯文本更长但不含上述特征的（例如 b 的提示词恰好以 a 的提示词开头）
    一律不算，避免误杀平级对话。
    """
    if len(cand) >= len(cur) or not cur.startswith(cand):
        return False
    extra = cur[len(cand):]
    if extra.startswith("\x00") and any(
            extra.startswith("\x00" + r + "\x00") for r in _ROLES):
        return True
    return any(mark in extra for mark in _INTERRUPT_MARKERS)


class ActiveSession(object):
    __slots__ = ("sid", "fingerprint", "abort", "started")

    def __init__(self, sid, fp, abort):
        self.sid = sid
        self.fingerprint = fp
        self.abort = abort            # bound method: adapter.abort_session
        self.started = time.time()


class SessionRegistry(object):
    """进程内活跃 zhanlu 会话表。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._items = {}             # sid -> ActiveSession

    def register(self, sid, fp, abort):
        if not sid:
            return
        with self._lock:
            self._items[sid] = ActiveSession(sid, fp, abort)
        log.info("session registered: sid=%s chars=%d active=%d",
                 sid, len(fp), len(self._items))

    def finish(self, sid):
        """chat() 正常/异常收尾时注销。"""
        with self._lock:
            existed = self._items.pop(sid, None) is not None
        if existed:
            log.info("session finished: sid=%s", sid)

    def discard(self, sid):
        """已被本请求 abort 后立即移出候选集，避免后续请求重复匹配。"""
        with self._lock:
            self._items.pop(sid, None)

    def pick_victim(self, fp):
        """返回唯一可安全清理的旧会话；有歧义一律返回 None。"""
        with self._lock:
            candidates = [
                s for s in self._items.values()
                if len(s.fingerprint) >= MIN_FINGERPRINT_LEN
                and _is_continuation(s.fingerprint, fp)
            ]
        if len(candidates) == 1:
            log.info("stale match: req_chars=%d candidates=%d chosen=%s cand_chars=%d",
                     len(fp), len(candidates), candidates[0].sid,
                     len(candidates[0].fingerprint))
            return candidates[0]
        log.info("stale skip: req_chars=%d candidates=%d (need exactly 1)",
                 len(fp), len(candidates))
        return None

    def select_duplicate(self, fp, min_age_sec=DUPLICATE_MIN_AGE_SEC, now=None):
        """返回唯一一个「与本次请求逐字相同、且足够年长」的活跃会话，否则 None。

        与 pick_victim 的区别：候选指纹**完全相等**（不是严格前缀），且调用方
        只用它来拒绝本次重放，**不会 abort 它**。年龄门槛是为了避免把用户
        手动在两个会话里短时间内用同一提示词发起的平级请求误判成重放。

        安全约束（延续「宁可漏、绝不误杀」）：
          - len(fp) >= MIN_FINGERPRINT_LEN（排除 hi 探活等通用短文本）
          - 指纹完全相等
          - 会话年龄 >= min_age_sec
          - 恰好 1 个候选；0 或 >= 2 一律返回 None
        """
        if len(fp) < MIN_FINGERPRINT_LEN:
            log.info("duplicate skip: req_chars=%d (below min)", len(fp))
            return None
        t = time.time() if now is None else now
        with self._lock:
            candidates = [
                s for s in self._items.values()
                if s.fingerprint == fp and (t - s.started) >= min_age_sec
            ]
        if len(candidates) == 1:
            log.info("duplicate match: req_chars=%d candidates=1 sid=%s age=%.1fs",
                     len(fp), candidates[0].sid, t - candidates[0].started)
            return candidates[0]
        log.info("duplicate skip: req_chars=%d candidates=%d (need exactly 1)",
                 len(fp), len(candidates))
        return None

    def snapshot(self):
        with self._lock:
            return [(s.sid, len(s.fingerprint)) for s in self._items.values()]


# 进程内单例：zhanlu adapter 共用；其他通道完全不接触。
ACTIVE_SESSIONS = SessionRegistry()
