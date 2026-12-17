"""Zhanlu(Kilo) 长任务实时进度读取。

背景：POST /session/{id}/message 一次性返回（agent 执行期间 HTTP 一个字节都不回），
Trae 客户端约 90s 读超时会先断报 4028。心跳帧保活解决了「不报错」，但任务期间
界面完全静默。本模块在心跳等待期间轮询 zl.exe 的会话库，把**思考过程 + 执行过程**
实时转成可读文本，经 delta.reasoning_content 推给客户端，尽量还原agent在做什么。

数据源：~/.local/share/zhanlu/zhanlu.db 的 part 表（已实测）：
  - WAL 模式，只读查询不阻塞 zl.exe 写入；有 part_session_idx 索引。
  - part 边执行边写，每轮 step-start→reasoning→tool→step-finish 间隔 1~3s。
  - reasoning: {"type":"reasoning","text":"..."}
  - tool: {"type":"tool","tool":"bash","callID":"...",
           "state":{"status":"running|completed|error","input":{...},"output":"...",
                    "title":..., "metadata":{"description":...}}}
  - tool 是**单行更新**语义：同一 callID 只有一行，status 从 running→completed 就地
    更新，time_updated 变大。故游标必须同时看 time_created 与 time_updated。

只读、按 session_id 精确隔离（每个请求一个 session，天然不串台）。
纯标准库；任何失败都降级为空，绝不影响主链路。
"""
import json
import os
import re
import sqlite3

DEFAULT_DB = os.path.expanduser("~/.local/share/zhanlu/zhanlu.db")

MAX_TEXT = 2000  # 单条文本上限，防止大段日志刷进对话

# 用真正的换行符分段，让 Trae 思考框能自然换行、展开看完整过程。
# 之前误以为 \n 导致覆盖，实际元凶是 ANSI 光标控制码(\x1b[K/\x1b[1G)与 \r，
# 这些已在下方清除；保留 \n 才能让客户端正常分段渲染。
SEP = "\n"

# 清理终端控制序列（PowerShell Nmap/curl 等会输出颜色与光标控制码）。
# 不清的话 Trae 吞掉不可见 ESC，把 "[32;1m" 当正文显示；
# \x1b[K(清行)/\x1b[1G(回行首)/\r 还会造成后续行覆盖前面的行。
_ANSI_RE = re.compile(
    r"\x1b\[[0-9;?]*[ -/]*[@-~]"        # CSI：颜色 / 光标控制
    r"|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)"  # OSC 超链接/标题
    r"|\x1b[@-Z\\-_]"                   # 单字符 ESC 控制
)
_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
# PowerShell 序列化的进度噪声（#< CLIXML <Objs…</Objs>），不是真正输出。
_CLIXML_RE = re.compile(r"#< CLIXML.*?</Objs>\s*", re.S)
_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
_LAT1_RE = re.compile(r"[\u0080-\u00ff]")


def _fix_mojibake(s):
    """还原被当 latin-1 解码的 GBK 中文（²»ÊÇ → 不是）。

    逐行判断：整行无真正的 CJK 且有 >=3 个 latin-1 补充区字符时，
    该行几乎必然是 GBK 误解码，尝试 latin-1→gbk。含真中文的行跳过，
    避免误伤本来就正确的 UTF-8 文本。
    """
    out = []
    for line in s.split("\n"):
        if not _CJK_RE.search(line) and len(_LAT1_RE.findall(line)) >= 3:
            try:
                line = line.encode("latin-1").decode("gbk")
            except Exception:  # noqa: BLE001
                pass
        out.append(line)
    return "\n".join(out)


def _clip(text, limit=MAX_TEXT):
    s = "" if text is None else str(text)
    s = _ANSI_RE.sub("", s)
    s = _CTRL_RE.sub("", s)
    s = _CLIXML_RE.sub("", s)
    s = _fix_mojibake(s)
    s = s.replace("\r\n", "\n").replace("\r", "\n")
    s = s.replace("\n", SEP)
    return s if len(s) <= limit else s[:limit] + "…(截断)"


class ZhanluKiloProgress:
    """按 session 增量读取 part，输出可读进度文本。

    用法：
        p = ZhanluKiloProgress(sid)
        for text in p.poll():      # 每次返回自上次以来的新事件文本
            yield reasoning_frame(text)
    """

    def __init__(self, sid, db_path=DEFAULT_DB):
        self.sid = sid
        self.db_path = db_path
        self._conn = None
        # 双游标：捕获新增行(time_created)与就地更新行(time_updated)
        self._max_created = 0
        self._max_updated = 0
        self._tool_states = {}   # callID -> status，避免重复发同一状态
        self._opened = False

    def _open(self):
        if self._opened:
            return self._conn is not None
        self._opened = True
        try:
            if not os.path.isfile(self.db_path):
                return False
            # uri 只读模式 + query_only 双保险，杜绝轮询端误写
            uri = "file:%s?mode=ro" % self.db_path.replace("\\", "/")
            conn = sqlite3.connect(uri, uri=True, timeout=5)
            conn.execute("pragma query_only=ON")
            self._conn = conn
            return True
        except Exception:  # noqa: BLE001
            self._conn = None
            return False

    def close(self):
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None

    def _tool_text(self, d):
        """把 tool part 转成一句可读的进度文本（不脱敏）。"""
        state = d.get("state") or {}
        status = state.get("status") or "running"
        tool = d.get("tool") or "tool"
        inp = state.get("input") or {}
        meta = state.get("metadata") or {}
        desc = meta.get("description") or state.get("title") or ""

        def block(text, limit):
            """命令/输出包进代码块：避免 grep 的 - / ** / ` 被当 Markdown 渲染，
            与进度说明文字视觉分离。空内容不产生空块。
            围栏长度自适应：输出里可能自带 ```mermaid 等代码块（如读取 progress.md），
            若外层也用 3 反引号会被内层提前闭合。取比内容里最长反引号串多 1 的长度
            （至少 3），保证成对闭合、内部围栏原样保留。"""
            t = _clip(text, limit)
            if not t.strip():
                return ""
            runs = [len(x) for x in re.findall(r"`+", t)] or [0]
            fence = "`" * max(3, max(runs) + 1)
            return fence + "text\n" + t + "\n" + fence

        if status == "running":
            if tool == "bash":
                cmd = inp.get("command") or ""
                return "[执行] %s%s%s%s" % (
                    tool, (" — " + _clip(desc, 120)) if desc else "", SEP, block(cmd, 500))
            if tool in ("write", "edit", "patch"):
                fp = inp.get("filePath") or inp.get("filepath") or ""
                return "[执行] %s %s" % (tool, _clip(fp, 200))
            return "[执行] %s%s" % (tool, (" — " + _clip(desc, 120)) if desc else "")

        if status == "completed":
            out = state.get("output") or meta.get("output") or ""
            line = "[完成] %s%s" % (tool, (" — " + _clip(desc, 120)) if desc else "")
            if out:
                b = block(out, 500)
                if b:
                    line += SEP + b
            return line

        if status == "error":
            err = state.get("error") or out_or(meta, "error") or ""
            return "[失败] %s%s%s" % (
                tool, (" — " + _clip(desc, 120)) if desc else "",
                (SEP + block(err, 300)) if err else "")

        return None

    def poll(self):
        """返回自上次调用以来的新进度文本列表（思考+执行），无新内容则 []。"""
        if not self.sid or not self._open():
            return []
        try:
            rows = self._conn.execute(
                "SELECT time_created, time_updated, data FROM part "
                "WHERE session_id=? AND (time_created>? OR time_updated>?) "
                "ORDER BY time_created, time_updated",
                (self.sid, self._max_created, self._max_updated),
            ).fetchall()
        except Exception:  # noqa: BLE001
            return []

        out = []
        for created, updated, raw in rows:
            self._max_created = max(self._max_created, created or 0)
            self._max_updated = max(self._max_updated, updated or 0)
            try:
                d = json.loads(raw)
            except Exception:  # noqa: BLE001
                continue
            typ = d.get("type")
            if typ == "reasoning":
                text = d.get("text")
                if text:
                    out.append(_clip(text))
            elif typ == "tool":
                cid = d.get("callID") or (d.get("state") or {}).get("input", {}).get("command", "")
                status = (d.get("state") or {}).get("status") or "running"
                key = (cid, status)
                if key in self._tool_states:
                    continue
                self._tool_states[key] = True
                text = self._tool_text(d)
                if text:
                    out.append(text)
        return out


def out_or(meta, key):
    return meta.get(key) if isinstance(meta, dict) else None
