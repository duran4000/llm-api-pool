"""
ZhanluKiloProgress 实时进度读取回归测试：

  P1 按 session_id 隔离（不串台）
  P2 增量游标：只返回 time_created > 游标的新 part
  P3 reasoning 原文还原
  P4 tool running→completed 就地更新也能捕获（time_updated 双游标）
  P5 同一 tool 状态不重复发
  P6 bash/write tool 文本格式（含 command / filePath，不脱敏）
  P7 数据库不存在 / 查询异常 → 优雅降级为空，不抛错
  P8 只读打开（query_only），不污染库
  P9 清 ANSI 颜色码/控制字符（Trae 会把 ESC 吞掉后显示 [32;1m）
  P10 保留原生换行 \n（Trae 思考框可分段展开；元凶是 ANSI/\r，已清除）

用临时 SQLite 库，结构对齐真实 zhanlu.db 的 part 表。
运行：C:/Python314/python.exe tests/test_zhanlu_kilo_progress.py
"""
import json
import os
import sqlite3
import sys
import tempfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

from zhanlu_kilo_progress import ZhanluKiloProgress  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS  %s" % name)
    else:
        FAIL += 1
        print("  FAIL  %s  %s" % (name, detail))


def make_db(rows):
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE part (id TEXT, message_id TEXT, session_id TEXT, "
              "time_created INTEGER, time_updated INTEGER, data TEXT)")
    for sid, tc, tu, data in rows:
        c.execute("INSERT INTO part VALUES (?,?,?,?,?,?)",
                  ("id%d" % tc, "m", sid, tc, tu, json.dumps(data, ensure_ascii=False)))
    c.commit()
    c.close()
    return path


def test_isolation_and_reasoning():
    rows = [
        ("ses_A", 1000, 1000, {"type": "reasoning", "text": "甲 session 的思考"}),
        ("ses_A", 2000, 2000, {"type": "text", "text": "甲正文"}),
        ("ses_B", 1500, 1500, {"type": "reasoning", "text": "乙 session 的思考"}),
    ]
    p = make_db(rows)
    pa = ZhanluKiloProgress("ses_A", db_path=p)
    ea = pa.poll()
    check("P1 按 session 隔离", ea == ["甲 session 的思考"], str(ea))
    check("P3 reasoning 原文", len(ea) == 1 and ea[0] == "甲 session 的思考")
    check("P2 增量：再 poll 无新内容", pa.poll() == [])
    pb = ZhanluKiloProgress("ses_B", db_path=p)
    check("P1 B session 独立读到", pb.poll() == ["乙 session 的思考"])
    pa.close(); pb.close(); os.unlink(p)


def test_tool_status_update():
    """tool 单行更新：time_created 是 running，time_updated 变 completed。"""
    running = {"type": "tool", "tool": "bash", "callID": "call-1",
               "state": {"status": "running",
                         "input": {"command": "dir C:\\", "description": "列目录"},
                         "time": {"start": 1000}}}
    completed = {"type": "tool", "tool": "bash", "callID": "call-1",
                 "state": {"status": "completed",
                           "input": {"command": "dir C:\\", "description": "列目录"},
                           "output": "file.txt\n", "time": {"start": 1000, "end": 3000}}}
    # 同一行：time_created=1000(running内容)，随后更新 time_updated=3000(completed内容)
    # 真实库是就地 UPDATE，这里用两行模拟不同游标时刻的快照
    p = make_db([("ses_T", 1000, 1000, running)])
    pr = ZhanluKiloProgress("ses_T", db_path=p)
    first = pr.poll()
    check("P6 running 文本含 command", any("[执行]" in x and "dir C:\\" in x for x in first),
          str(first))
    check("P4 首轮捕获 running", len(first) == 1)

    # 模拟就地更新：把该行 data 换成 completed、time_updated 推到 3000
    c = sqlite3.connect(p)
    c.execute("UPDATE part SET data=?, time_updated=3000 WHERE session_id='ses_T'",
              (json.dumps(completed, ensure_ascii=False),))
    c.commit(); c.close()
    second = pr.poll()
    check("P4 time_updated 捕获完成态", any("[完成]" in x for x in second), str(second))
    check("P5 同状态不重复", pr.poll() == [])
    pr.close(); os.unlink(p)


def test_tool_formats():
    tools = [
        {"type": "tool", "tool": "write", "callID": "w1",
         "state": {"status": "running",
                   "input": {"filePath": "X:/Temp/a.txt", "content": "OK"}}},
        {"type": "tool", "tool": "bash", "callID": "b1",
         "state": {"status": "error", "error": "access denied",
                   "input": {"command": "del x"}}},
    ]
    p = make_db([("ses_F", i * 1000 + 1000, i * 1000 + 1000, t)
                 for i, t in enumerate(tools)])
    pr = ZhanluKiloProgress("ses_F", db_path=p)
    ev = pr.poll()
    check("P6 write 含 filePath", any("[执行] write" in x and "X:/Temp/a.txt" in x for x in ev),
          str(ev))
    check("P6 error 文本", any("[失败] bash" in x and "access denied" in x for x in ev), str(ev))
    pr.close(); os.unlink(p)


def test_ansi_and_newline():
    """真实 tool output 带 ANSI 颜色码与 \r\n：清控制字符、保留自然换行。"""
    rows = [
        ("ses_C", 1000, 1000,
         {"type": "tool", "tool": "bash", "callID": "ansi1",
          "state": {"status": "completed",
                    "input": {"command": "Get-ChildItem"},
                    "output": "\x1b[32;1mFullName \x1b[0m\x1b[32;1m Length\x1b[0m"
                              "\r\nfile.txt\r\n"}}),
        ("ses_C", 2000, 2000,
         {"type": "reasoning", "text": "第一行\n第二行\r\n第三行"}),
    ]
    p = make_db(rows)
    pr = ZhanluKiloProgress("ses_C", db_path=p)
    ev = pr.poll()
    check("P9 ANSI 颜色码被清除",
          all("\x1b" not in x and "[32;1m" not in x for x in ev), str(ev))
    check("P9 控制字符(\\r)被清除", all("\r" not in x for x in ev), str(ev))
    check("P10 保留自然换行(\\n)", any("\n" in x for x in ev), str(ev))
    check("P10 不再使用 ⏎ 占位符", all("⏎" not in x for x in ev), str(ev))
    check("P9 正文内容未丢",
          any("FullName" in x and "file.txt" in x for x in ev), str(ev))
    pr.close(); os.unlink(p)


def test_mojibake_and_codeblock():
    """真实 grep 输出：GBK 乱码还原 + markdown 符号包进代码块 + CLIXML 噪声去除。"""
    rows = [
        ("ses_M", 1000, 1000,
         {"type": "tool", "tool": "bash", "callID": "m1",
          "state": {"status": "completed",
                    "input": {"command": "findstr SKILL.md"},
                    "output": "²»ÊÇÄÚ²¿»òÍâ²¿ÃüÁî\r\n"
                              "SKILL.md:23:   - **合规** `start` 说明\r\n"
                              "#< CLIXML\r\n<Objs Version=\"1.1\"><Obj S=\"progress\"/></Objs>"}}),
    ]
    p = make_db(rows)
    pr = ZhanluKiloProgress("ses_M", db_path=p)
    ev = pr.poll()
    text = ev[0] if ev else ""
    check("P11 GBK 乱码还原", "不是内部或外部命令" in text, repr(text))
    check("P11 CLIXML 噪声去除", "CLIXML" not in text and "<Objs" not in text, repr(text))
    check("P11 output 包进代码块", "```text" in text and text.rstrip().endswith("```"), repr(text))
    check("P11 markdown 符号保留在块内", "- **合规**" in text, repr(text))
    check("P11 说明文字在块外", text.startswith("[完成] bash"), repr(text))
    pr.close(); os.unlink(p)


def test_degrade_and_readonly():
    pr = ZhanluKiloProgress("ses_X", db_path="/nonexistent/path/zhanlu.db")
    check("P7 库不存在降级空", pr.poll() == [])
    pr.close()

    rows = [("ses_R", 1000, 1000, {"type": "reasoning", "text": "x"})]
    p = make_db(rows)
    pr = ZhanluKiloProgress("ses_R", db_path=p)
    pr.poll()
    # 用另一连接只读打开确认库未被写坏
    ok = True
    try:
        c = sqlite3.connect(p)
        c.execute("SELECT count(*) FROM part").fetchone()
        c.close()
    except Exception:
        ok = False
    check("P8 只读不破坏库", ok)
    pr.close(); os.unlink(p)


def main():
    print("=== zhanlu progress tests ===")
    test_isolation_and_reasoning()
    test_tool_status_update()
    test_tool_formats()
    test_ansi_and_newline()
    test_mojibake_and_codeblock()
    test_degrade_and_readonly()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
