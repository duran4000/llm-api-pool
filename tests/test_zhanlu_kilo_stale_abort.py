"""「停止后继续」清理同一对话旧任务的回归测试。

核心安全要求（用户明确）：a、b 两个会话都有后台任务时，在 a 点停止再继续，
只清理 a 的旧任务，**绝不能杀掉 b**。

规则：fingerprint（规范化文本流）严格前缀（候选必须短于本次请求）+ 唯一候选
才 abort；0 个 / >=2 个（含 a、b 同提示词并列）一律不清理。宁可漏清，绝不误杀。

2026-12-15 09:03 真实踩空回归：Trae 的「继续」不追加新 message，而是把
[Request interrupted by user] 与 <user_input>继续</user_input> 追加回原 user
消息末尾（messages 条数不变）。旧版按「逐条 hash 序列」判定必然 candidates=0，
新旧任务并行。现按文本前缀判定，见 [G] 组。

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_stale_abort.py
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

import zhanlu_kilo_sessions as zs  # noqa: E402
import zhanlu_kilo  # noqa: E402
import zhanlu_kilo as zhanlu  # noqa: E402
from zhanlu_kilo import ZhanluKiloAdapter  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS", name)
    else:
        FAIL += 1
        print("  FAIL", name, detail)


def msg(role, text):
    return {"role": role, "content": text}


# system 必须足够长：真实 Trae system 约 15000 字符；测试里也需超过
# MIN_FINGERPRINT_LEN，否则候选会被「太短不参与」规则排除。
_LSYS = ("[系统指令]\n你是 Trae 助手，负责软件工程任务。\n"
         + "工作目录、可用 Shell 与运行环境说明行。\n" * 20)

# Trae 真实「继续」追加在原 user 消息末尾的内容（实测多出 814 字符，此处同形态）
INTERRUPT_SUFFIX = (
    "\n\n[Request interrupted by user]\n\n"
    "<system-reminder>\nShell: powershell7+\nDefault cwd: x:\\20261213\n"
    "</system-reminder>\n\n<user_input>\n继续\n</user_input>\n\n")


def sysmsg(text=_LSYS):
    return msg("system", text)


def conversation(first_user, tail=None, user_suffix=""):
    """构造一轮对话的 messages。

    tail: 追加新消息（另一种客户端可能的续接形态）
    user_suffix: 追加到同一条 user 末尾（Trae 真实「继续」形态）
    """
    out = [sysmsg(), msg("user", first_user + user_suffix)]
    if tail:
        out.extend(tail)
    return out


def trae_continue(first_user):
    """Trae 真实「继续」：messages 条数不变，只在原 user 末尾追加中断标记。"""
    return conversation(first_user, user_suffix=INTERRUPT_SUFFIX)


# ---------------------------------------------------------------- A 指纹
def test_fingerprint():
    print("\n[A] fingerprint 规范化（文本流）")
    a = conversation("统计 X 盘大小")
    b = conversation("统计 X 盘大小")
    check("A1 同内容得到相同指纹", zs.fingerprint(a) == zs.fingerprint(b))
    check("A2 不同首条 user 得到不同指纹",
          zs.fingerprint(a) != zs.fingerprint(conversation("跑 45 步测试")))
    check("A3 指纹是文本流(非消息条数)", isinstance(zs.fingerprint(a), str)
          and len(zs.fingerprint(a)) > zs.MIN_FINGERPRINT_LEN)
    check("A3b 末尾是最后一条消息文本(前缀判定前提)",
          zs.fingerprint(a).endswith("统计 X 盘大小"))

    list_ver = [sysmsg(), {"role": "user",
                           "content": [{"type": "text", "text": "统计 X 盘大小"}]}]
    check("A4 list[text] 与 str 等价", zs.fingerprint(a) == zs.fingerprint(list_ver))

    # assistant 正文里的进度标记必须剥离，否则同一条历史在两轮里文本不同
    with_progress = a + [msg("assistant",
                             "正文<!--zl-progress-->\n进度1\n<!--/zl-progress-->")]
    without_progress = a + [msg("assistant", "正文")]
    check("A5 assistant 进度标记被剥离",
          zs.fingerprint(with_progress) == zs.fingerprint(without_progress))

    check("A6 未知 role 被忽略",
          zs.fingerprint(a) == zs.fingerprint(a + [msg("tool", "xxx")]))
    check("A7 空 messages 返回空文本", zs.fingerprint([]) == "")
    check("A8 续接请求严格长于原请求（追加消息形态）",
          len(zs.fingerprint(conversation("统计 X 盘大小",
                                          [msg("assistant", "半截"), msg("user", "继续")])))
          > len(zs.fingerprint(a)))
    check("A9 续接请求严格长于原请求（Trae 同条追加形态）",
          len(zs.fingerprint(trae_continue("统计 X 盘大小")))
          > len(zs.fingerprint(a)))
    check("A10 原请求是 Trae 续接请求的严格文本前缀",
          zs.fingerprint(trae_continue("统计 X 盘大小")).startswith(zs.fingerprint(a)))
    check("A11 两种形态 messages 条数相同（真实踩空条件）",
          len(trae_continue("统计 X 盘大小")) == len(a) == 2)


# ---------------------------------------------------------------- B 登记表
def _reg():
    return zs.SessionRegistry()


def _fake_abort(sid):
    return True


def test_registry_core():
    print("\n[B] 登记表核心匹配")
    r = _reg()
    fp_a = zs.fingerprint(conversation("统计 X 盘大小"))
    fp_cont = zs.fingerprint(conversation(
        "统计 X 盘大小", [msg("assistant", "半截"), msg("user", "继续")]))
    r.register("sid_a", fp_a, _fake_abort)
    v = r.pick_victim(fp_cont)
    check("B1 唯一严格前缀 -> 选中 a", v is not None and v.sid == "sid_a")
    check("B2 前缀关系成立", fp_cont.startswith(fp_a))

    r2 = _reg()
    r2.register("sid_a", fp_a, _fake_abort)
    check("B3 不同对话的首条 user -> None", r2.pick_victim(zs.fingerprint(
        trae_continue("别的任务"))) is None)

    r3 = _reg()
    r3.register("sid_a", fp_a, _fake_abort)
    r3.finish("sid_a")
    check("B4 finish 后不再成为候选", r3.pick_victim(fp_cont) is None)

    r4 = _reg()
    r4.register("sid_a", fp_a, _fake_abort)
    r4.discard("sid_a")
    check("B5 discard 后不再成为候选", r4.pick_victim(fp_cont) is None)
    check("B6 snapshot 反映注销", r4.snapshot() == [])

    # 历史被改写：前缀对不上 -> 不清理
    r5 = _reg()
    r5.register("sid_a", fp_a, _fake_abort)
    rewritten = [sysmsg(_LSYS + "\n已改写"), msg("user", "统计 X 盘大小"),
                 msg("assistant", "半截"), msg("user", "继续")]
    check("B7 历史被改写 -> None", r5.pick_victim(zs.fingerprint(rewritten)) is None)

    # 极短文本（健康探测）不参与，避免通用前缀误判
    r6 = _reg()
    short_fp = zs.fingerprint([msg("user", "hi")])
    r6.register("sid_a", short_fp, _fake_abort)
    check("B8 短文本不参与候选", len(short_fp) < zs.MIN_FINGERPRINT_LEN
          and r6.pick_victim(fp_cont) is None)


def test_ab_never_kill_b():
    """用户核心场景：a、b 都有后台任务，a 停止后继续。"""
    print("\n[C] a/b 双会话安全（核心）")
    fp_a = zs.fingerprint(conversation("统计 X 盘大小"))
    fp_b = zs.fingerprint(conversation("跑 45 步测试"))
    fp_a_cont = zs.fingerprint(conversation(
        "统计 X 盘大小", [msg("assistant", "半截"), msg("user", "继续")]))

    r = _reg()
    r.register("sid_a", fp_a, _fake_abort)
    r.register("sid_b", fp_b, _fake_abort)
    v = r.pick_victim(fp_a_cont)
    check("C1 只选中 a，绝不选中 b",
          v is not None and v.sid == "sid_a", "victim=%s" % (v and v.sid))
    check("C2 b 仍留在活跃表", any(s == "sid_b" for s, _ in r.snapshot()))
    check("C3 b 的历史不是 a 续接请求的前缀", not fp_a_cont.startswith(fp_b))

    # a、b 用完全相同提示词：两个候选并列 -> 一个都不清（宁可漏清）
    r2 = _reg()
    r2.register("sid_a", fp_a, _fake_abort)
    r2.register("sid_b", fp_a, _fake_abort)
    v2 = r2.pick_victim(fp_a_cont)
    check("C4 同提示词并列 -> None（不误杀 b）", v2 is None)
    check("C5 两个会话都保留", len(r2.snapshot()) == 2)

    # 等长平级请求：a 先建、b 后到（同提示词）——b 绝不能把 a 当旧任务清掉
    r3 = _reg()
    r3.register("sid_a", fp_a, _fake_abort)
    v3 = r3.pick_victim(fp_a)
    check("C6 等长平级请求 -> None（严格前缀）", v3 is None)
    check("C7 a 仍在活跃表", any(s == "sid_a" for s, _ in r3.snapshot()))

    # 正常完成的会话已注销，后续多轮不会误清
    r4 = _reg()
    r4.register("sid_a", fp_a, _fake_abort)
    r4.finish("sid_a")
    r4.register("sid_b", fp_b, _fake_abort)
    check("C8 已结束的 a 不会被算进候选", r4.pick_victim(fp_a_cont) is None)


# ---------------------------------------------------------------- G 真实形态回归
def test_trae_real_continue():
    """09:03 真实踩空回归：同条 user 追加中断标记，且不误杀 b。"""
    print("\n[G] Trae 真实「继续」形态（本次踩空回归）")
    fp_a = zs.fingerprint(conversation("后台任务中止验证 45 步"))
    fp_b = zs.fingerprint(conversation("另一条完全不同的长任务"))
    fp_cont = zs.fingerprint(trae_continue("后台任务中止验证 45 步"))

    r = _reg()
    r.register("sid_a", fp_a, _fake_abort)
    v = r.pick_victim(fp_cont)
    check("G1 同条追加形态命中唯一候选 a", v is not None and v.sid == "sid_a",
          "victim=%s" % (v and v.sid))
    check("G2 候选字符数严格短于本次请求", len(fp_a) < len(fp_cont))
    check("G3 前缀关系由文本而非条数判定",
          fp_cont.startswith(fp_a) and len(trae_continue("后台任务中止验证 45 步")) == 2)

    # a、b 双活跃：a 的继续请求只清 a
    r2 = _reg()
    r2.register("sid_a", fp_a, _fake_abort)
    r2.register("sid_b", fp_b, _fake_abort)
    v2 = r2.pick_victim(fp_cont)
    check("G4 双活跃时只选中 a", v2 is not None and v2.sid == "sid_a")
    check("G5 b 不是 a 续接请求的前缀", not fp_cont.startswith(fp_b))
    check("G6 b 仍在活跃表", any(s == "sid_b" for s, _ in r2.snapshot()))

    # 同提示词平级：等长 -> 不清理
    r3 = _reg()
    r3.register("sid_a", fp_a, _fake_abort)
    check("G7 同提示词平级请求 -> None", r3.pick_victim(fp_a) is None)

    # 同提示词双活跃 + 继续 -> 2 候选，保守不清理
    r4 = _reg()
    r4.register("sid_a", fp_a, _fake_abort)
    r4.register("sid_b", fp_a, _fake_abort)
    check("G8 同提示词双活跃并列 -> None", r4.pick_victim(fp_cont) is None)

    # 追加内容不同但同为 a 的续接（例如「再试一次」）仍应命中
    other_suffix = INTERRUPT_SUFFIX.replace("继续", "再试一次")
    fp_cont2 = zs.fingerprint(conversation(
        "后台任务中止验证 45 步", user_suffix=other_suffix))
    r5 = _reg()
    r5.register("sid_a", fp_a, _fake_abort)
    v5 = r5.pick_victim(fp_cont2)
    check("G9 不同续接指令仍命中 a", v5 is not None and v5.sid == "sid_a")

    # 关键防误杀：b 的提示词恰好以 a 的提示词为前缀，但只是普通延长，
    # 不含中断标记、也不是追加新消息 -> 绝不能把 a 当旧任务清掉
    longer_b = conversation("后台任务中止验证 45 步，并额外统计目录数量")
    fp_longer_b = zs.fingerprint(longer_b)
    check("G10 前缀式平级延长确为文本前缀", fp_longer_b.startswith(fp_a))
    r6 = _reg()
    r6.register("sid_a", fp_a, _fake_abort)
    check("G11 无续接特征 -> None（不误杀 a）",
          r6.pick_victim(fp_longer_b) is None)
    check("G12 a 仍在活跃表", any(s == "sid_a" for s, _ in r6.snapshot()))

    # 形态判定函数本身的边界
    check("G13 等长不算续接", not zs._is_continuation(fp_a, fp_a))
    check("G14 追加新消息算续接", zs._is_continuation(fp_a, zs.fingerprint(
        conversation("后台任务中止验证 45 步",
                     [msg("assistant", "半截"), msg("user", "继续")]))))
    check("G15 同条追加中断标记算续接", zs._is_continuation(fp_a, fp_cont))


# ---------------------------------------------------------------- D 配置
def test_config():
    print("\n[D] 配置开关")
    a = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent"})
    check("D1 默认开启", a.auto_abort_stale is True)
    b = ZhanluKiloAdapter.from_config("zl", {
        "name": "t", "zl_path": "/nonexistent", "auto_abort_stale": False})
    check("D2 显式关闭生效", b.auto_abort_stale is False)
    check("D3 long_task_timeout 不受影响",
          a.long_task_timeout == zhanlu.DEFAULT_LONG_TASK_TIMEOUT)

    from config_editor import validate_config
    cfg = {"channels": [{"id": "zl", "kind": "zhanlu_kilo", "name": "t", "zl_path": ""}]}
    clean, errors, _ = validate_config(cfg, old_cfg=cfg)
    zl = next(c for c in clean["channels"] if c["id"] == "zl")
    check("D4 校验默认写入 true", zl.get("auto_abort_stale") is True)
    check("D5 校验无错误", not errors, errors[:2])

    cfg2 = {"channels": [{"id": "zl", "kind": "zhanlu_kilo", "name": "t",
                          "zl_path": "", "auto_abort_stale": False}]}
    clean2, errors2, _ = validate_config(cfg2, old_cfg=cfg2)
    zl2 = next(c for c in clean2["channels"] if c["id"] == "zl")
    check("D6 校验保留 false", zl2.get("auto_abort_stale") is False)
    check("D7 校验无错误", not errors2, errors2[:2])


# ---------------------------------------------------------------- E chat 集成
class SpyRegistry(zs.SessionRegistry):
    """记录 register/finish/discard 事件，便于断言执行顺序。"""

    def __init__(self, events):
        super().__init__()
        self.events = events

    def register(self, sid, fp, abort, meta=None):
        self.events.append("register:" + sid)
        return super().register(sid, fp, abort, meta)

    def finish(self, sid):
        self.events.append("finish:" + sid)
        return super().finish(sid)

    def discard(self, sid):
        self.events.append("discard:" + sid)
        return super().discard(sid)


def _mk_adapter(events, auto=True):
    a = ZhanluKiloAdapter.from_config("zl", {
        "name": "t", "zl_path": "/nonexistent", "auto_abort_stale": auto})
    a._ensure_server = lambda: ("http://127.0.0.1:49999", "Basic x")
    a._new_session = lambda base, auth: (events.append("new_session") or {"id": "sid_new"})
    a._request = lambda *args, **kw: (events.append("request") or
                                      {"info": {"tokens": {"input": 1, "output": 2}},
                                       "parts": []})
    a._fetch_reasoning = lambda *args, **kw: ""
    a._extract_text = lambda d: "ok"
    a._extract_reasoning = lambda d: ""
    a._sse_chunks = lambda *args, **kw: iter([])
    a.abort_session = lambda sid: (events.append("abort:" + sid) or True)
    orig_diag = zhanlu._diag_message
    zhanlu._diag_message = lambda *args, **kw: None
    return a, events, orig_diag


def test_chat_integration():
    print("\n[E] chat() 集成（mock 上游）")
    orig = zhanlu.ACTIVE_SESSIONS
    fp_old = zs.fingerprint(conversation("统计 X 盘大小"))
    body_cont = {"model": "deepseek-v4.1-flash",
                 "messages": conversation(
                     "统计 X 盘大小", [msg("assistant", "半截"), msg("user", "继续")])}

    # E1~E6 有唯一旧任务：先 abort，再 new_session；登记/注销顺序正确。
    # victim.abort 是「登记时绑定的 adapter.abort_session」（可能属于另一个
    # adapter），所以给旧会话单独绑一个写 events 的回调。
    events = []
    zh_reg = SpyRegistry(events)
    zhanlu.ACTIVE_SESSIONS = zh_reg
    zh_reg.register("sid_old", fp_old,
                    lambda sid: (events.append("abort:" + sid) or True))
    events.clear()  # 只记录 chat() 内的动作，排除准备阶段的 register
    a, _, orig_diag = _mk_adapter(events, True)
    try:
        a.chat(body_cont, stream=True)
        check("E1 先 abort 旧任务", bool(events) and events[0] == "abort:sid_old",
              events[:6])
        check("E2 abort 在 new_session 之前",
              "abort:sid_old" in events and "new_session" in events
              and events.index("abort:sid_old") < events.index("new_session"),
              events[:6])
        check("E3 旧会话被移出候选", "discard:sid_old" in events, events[:6])
        check("E4 新会话已登记", "register:sid_new" in events, events[:6])
        check("E5 收尾注销新会话", "finish:sid_new" in events
              and events.index("finish:sid_new") > events.index("register:sid_new"),
              events[:6])
        check("E6 最终活跃表为空", zh_reg.snapshot() == [], zh_reg.snapshot())
    finally:
        zhanlu._diag_message = orig_diag
        zhanlu.ACTIVE_SESSIONS = orig

    # E7 关闭开关：不清理
    events2 = []
    zh_reg2 = SpyRegistry(events2)
    zhanlu.ACTIVE_SESSIONS = zh_reg2
    zh_reg2.register("sid_old", fp_old,
                     lambda sid: (events2.append("abort:" + sid) or True))
    a2, _, orig_diag2 = _mk_adapter(events2, False)
    try:
        a2.chat(body_cont, stream=True)
        check("E7 开关关闭 -> 不调用 abort",
              not any(e.startswith("abort:") for e in events2), events2[:6])
        check("E8 旧会话仍在活跃表",
              any(s == "sid_old" for s, _ in zh_reg2.snapshot()))
    finally:
        zhanlu._diag_message = orig_diag2
        zhanlu.ACTIVE_SESSIONS = orig

    # E9 无候选（不同对话的新请求）-> 不清理
    events3 = []
    zh_reg3 = SpyRegistry(events3)
    zhanlu.ACTIVE_SESSIONS = zh_reg3
    zh_reg3.register("sid_old", fp_old,
                     lambda sid: (events3.append("abort:" + sid) or True))
    a3, _, orig_diag3 = _mk_adapter(events3, True)
    body_other = {"model": "deepseek-v4.1-flash",
                  "messages": trae_continue("完全不相关的任务")}
    try:
        a3.chat(body_other, stream=True)
        check("E9 不同对话 -> 不 abort",
              not any(e.startswith("abort:") for e in events3), events3[:6])
    finally:
        zhanlu._diag_message = orig_diag3
        zhanlu.ACTIVE_SESSIONS = orig

    # E10 上游异常也要注销，避免残留候选
    events4 = []
    zh_reg4 = SpyRegistry(events4)
    zhanlu.ACTIVE_SESSIONS = zh_reg4
    a4, _, orig_diag4 = _mk_adapter(events4, True)
    def boom(*args, **kw):
        raise RuntimeError("mock upstream failure")
    a4._request = boom
    try:
        try:
            a4.chat(body_cont, stream=True)
        except RuntimeError:
            pass
        check("E10 异常路径仍注销", zh_reg4.snapshot() == [], zh_reg4.snapshot())
    finally:
        zhanlu._diag_message = orig_diag4
        zhanlu.ACTIVE_SESSIONS = orig

    # E11~E13 Trae 真实形态走完整 chat()：先 abort 旧任务再建新 session
    events5 = []
    zh_reg5 = SpyRegistry(events5)
    zhanlu.ACTIVE_SESSIONS = zh_reg5
    zh_reg5.register("sid_real", fp_old,
                     lambda sid: (events5.append("abort:" + sid) or True))
    events5.clear()
    a5, _, orig_diag5 = _mk_adapter(events5, True)
    body_real = {"model": "deepseek-v4.1-flash",
                 "messages": trae_continue("统计 X 盘大小")}
    try:
        a5.chat(body_real, stream=True)
        check("E11 真实形态触发 abort", "abort:sid_real" in events5, events5[:6])
        check("E12 abort 早于 new_session",
              "abort:sid_real" in events5 and "new_session" in events5
              and events5.index("abort:sid_real") < events5.index("new_session"),
              events5[:6])
        check("E13 新会话正常登记并注销",
              "register:sid_new" in events5 and "finish:sid_new" in events5,
              events5[:6])
    finally:
        zhanlu._diag_message = orig_diag5
        zhanlu.ACTIVE_SESSIONS = orig


def test_no_other_channel_impact():
    print("\n[F] 不影响其他通道")
    import official  # noqa: F401
    src = Path(ROOT / "app" / "adapters" / "official.py").read_text("utf-8")
    check("F1 其他通道不引用登记表", "zhanlu_kilo_sessions" not in src)
    routes_src = Path(ROOT / "app" / "routes.py").read_text("utf-8")
    check("F2 routes 未改动断开链路", "SSE disconnect" in routes_src)
    check("F3 单例存在", zs.ACTIVE_SESSIONS is not None)


# ------------------------------------------------------- H 逐字重放拦截（方案A）
def test_replay_dedupe():
    """2026-12-15 实测：Trae 云端按 ~300s 原样重放同一 round 的请求。"""
    print("\n[H] 逐字相同的重放请求（只拒绝本次，绝不 abort 已有会话）")
    import time
    orig = zhanlu.ACTIVE_SESSIONS
    fp = zs.fingerprint(conversation("统计 X 盘大小"))
    t = time.time()

    # H1~H5 select_duplicate 的选择规则
    reg = zs.SessionRegistry()
    reg.register("sid_a", fp, lambda sid: True)
    check("H1 短指纹不参与去重",
          zs.SessionRegistry().select_duplicate("hi", now=t + 999) is None)
    check("H2 逐字相同且足够年长 → 命中唯一",
          reg.select_duplicate(fp, now=t + 300).sid == "sid_a")
    check("H3 年龄不足 → 放过（保护 a/b 短时间内同提示词）",
          reg.select_duplicate(fp, now=t + 30) is None)
    check("H4 严格前缀不算重复（仍归 pick_victim 管）",
          reg.select_duplicate(fp + "\x00user\x00继续", now=t + 300) is None)
    reg.register("sid_b", fp, lambda sid: True)
    check("H5 两个等长候选 → 有歧义一律放过",
          reg.select_duplicate(fp, now=t + 300) is None)

    # H6~H10 chat() 命中去重：不建会话、不调上游、不 abort、不登记
    events = []
    killed = []
    reg2 = SpyRegistry(events)
    reg2.register("sid_running", fp,
                  lambda sid: (killed.append(sid) or True))
    reg2._items["sid_running"].started = t - 300
    zhanlu.ACTIVE_SESSIONS = reg2
    a, _, orig_diag = _mk_adapter(events, True)
    body = {"model": "deepseek-v4.1-flash",
            "messages": conversation("统计 X 盘大小")}
    events.clear()
    try:
        result, model, usage = a.chat(body, stream=False)
        check("H6 不新建 session", "new_session" not in events, events)
        check("H7 不调上游 /message", "request" not in events, events)
        check("H8 不登记也不注销", not any(
            e.startswith(("register:", "finish:", "discard:")) for e in events), events)
        check("H9 绝不 abort 已有会话", killed == [] and "abort:" not in str(events))
        # 2026-12-16：空 content 被 Trae 判 3003 empty stream 反复重试，改为
        # 带 zl-progress 标记的非空提示（下一轮回传时剥离，usage 仍全 0）。
        _dedup_text = result["choices"][0]["message"]["content"]
        check("H10 返回非空提示终态 + usage 全 0",
              bool(_dedup_text.strip())
              and "<!--zl-progress-->" in _dedup_text
              and result["choices"][0]["finish_reason"] == "stop"
              and ZhanluKiloAdapter._strip_progress(_dedup_text).strip() == ""
              and usage["prompt_tokens"] == 0
              and usage["completion_tokens"] == 0
              and usage["total_tokens"] == 0
              and usage.get("_dedup") is True, (result, usage))
        check("H11 原活跃会话仍在表里",
              reg2.snapshot() == [("sid_running", len(fp))], reg2.snapshot())

        # H12 流式路径同样返回非空提示终态帧（走 _sse_chunks，不依赖上游）
        stream_result, _, usage_s = a.chat(body, stream=True)
        frames = list(stream_result)
        check("H12 流式非空提示含 stop 与 [DONE]",
              any(b'"finish_reason": "stop"' in f for f in frames)
              and b"data: [DONE]\n\n" in frames
              and any(b"zl-progress" in f for f in frames)
              and usage_s["total_tokens"] == 0
              and usage_s.get("_dedup") is True, frames)
    finally:
        zhanlu._diag_message = orig_diag
        zhanlu.ACTIVE_SESSIONS = orig

    # H13 关掉开关后恢复原行为：正常建会话
    events2 = []
    reg3 = SpyRegistry(events2)
    reg3.register("sid_running", fp, lambda sid: True)
    reg3._items["sid_running"].started = t - 300
    zhanlu.ACTIVE_SESSIONS = reg3
    a2, _, orig_diag2 = _mk_adapter(events2, True)
    a2.dedupe_replay = False
    try:
        a2.chat(body, stream=True)
        check("H13 开关关闭后正常建会话", "new_session" in events2, events2)
    finally:
        zhanlu._diag_message = orig_diag2
        zhanlu.ACTIVE_SESSIONS = orig

    # H14~H16 配置链路
    from config_editor import validate_config
    d = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent"})
    check("H14 去重默认开、保活默认 60s",
          d.dedupe_replay is True and d.silent_keepalive_sec == 60.0)
    cfg = {"channels": [{"id": "zl", "kind": "zhanlu_kilo", "name": "t",
                         "zl_path": "", "dedupe_replay": False,
                         "silent_keepalive_sec": 0}]}
    clean, errors, _ = validate_config(cfg, old_cfg=cfg)
    zl = next(c for c in clean["channels"] if c["id"] == "zl")
    check("H15 校验保留显式关闭值",
          zl.get("dedupe_replay") is False and zl.get("silent_keepalive_sec") == 0.0
          and not errors, (zl, errors[:2]))
    cfg_bad = {"channels": [{"id": "zl", "kind": "zhanlu_kilo", "name": "t",
                             "zl_path": "", "silent_keepalive_sec": -1}]}
    _, errors_bad, _ = validate_config(cfg_bad, old_cfg=cfg_bad)
    check("H16 负数保活间隔被拦下", any("silent_keepalive_sec" in e for e in errors_bad),
          errors_bad[:2])


def test_progress_as_content_config():
    """[I] 进度双通道配置项：默认关、可热重载切回、校验链路完整。"""
    print("\n[I] progress_as_content 配置")
    from config_editor import validate_config
    a = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent"})
    check("I1 adapter 默认关闭双通道", a.progress_as_content is False)
    b = ZhanluKiloAdapter.from_config("zl", {
        "name": "t", "zl_path": "/nonexistent", "progress_as_content": True})
    check("I2 显式打开生效", b.progress_as_content is True)
    check("I3 与既有开关互不干扰",
          b.auto_abort_stale is True and b.dedupe_replay is True
          and b.silent_keepalive_sec == zhanlu.DEFAULT_SILENT_KEEPALIVE_SEC)

    cfg = {"channels": [{"id": "zl", "kind": "zhanlu_kilo", "name": "t", "zl_path": ""}]}
    clean, errors, _ = validate_config(cfg, old_cfg=cfg)
    zl = next(c for c in clean["channels"] if c["id"] == "zl")
    check("I4 校验写入默认 false", zl.get("progress_as_content") is False)
    check("I5 校验无错误", not errors, errors[:2])

    cfg2 = {"channels": [{"id": "zl", "kind": "zhanlu_kilo", "name": "t",
                          "zl_path": "", "progress_as_content": True,
                          "silent_keepalive_sec": 240}]}
    clean2, errors2, _ = validate_config(cfg2, old_cfg=cfg2)
    zl2 = next(c for c in clean2["channels"] if c["id"] == "zl")
    check("I6 校验保留 true", zl2.get("progress_as_content") is True)
    check("I7 校验不误改保活间隔", zl2.get("silent_keepalive_sec") == 240.0)
    check("I8 校验无错误", not errors2, errors2[:2])
    c = ZhanluKiloAdapter.from_config("zl", zl2)
    check("I9 校验结果可直接构造 adapter", c.progress_as_content is True
          and c.silent_keepalive_sec == 240.0)


def main():
    test_fingerprint()
    test_registry_core()
    test_ab_never_kill_b()
    test_trae_real_continue()
    test_config()
    test_chat_integration()
    test_no_other_channel_impact()
    test_replay_dedupe()
    test_progress_as_content_config()
    print("\n%d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
