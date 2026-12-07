"""
启动参数回归测试：所有 uvicorn 启动入口必须禁用访问日志与 X-Forwarded-For。
运行：C:/Python314/python.exe tests/test_launch_flags.py
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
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


def test_launch_flags():
    tray = (ROOT / "tray.py").read_text(encoding="utf-8")
    bat = (ROOT / "start.bat").read_text(encoding="utf-8", errors="replace")
    docs = (ROOT / "docs" / "DEVNOTES.md").read_text(encoding="utf-8")
    check("托盘启动禁用代理头", "--no-proxy-headers" in tray, "tray.py")
    check("start.bat 禁用代理头", "--no-proxy-headers" in bat, "start.bat")
    check("文档启动示例禁用代理头", "--no-proxy-headers" in docs, "DEVNOTES.md")
    check("托盘启动禁用访问日志", "--no-access-log" in tray, "tray.py")
    check("start.bat 禁用访问日志", "--no-access-log" in bat, "start.bat")
    check("文档启动示例禁用访问日志", "--no-access-log" in docs, "DEVNOTES.md")


if __name__ == "__main__":
    test_launch_flags()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
