"""
托盘自愈回归测试：端口探测假阴性不得误杀活服务。
运行：C:/Python314/python.exe tests/test_tray_selfheal.py
"""
import ast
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


def test_should_heal():
    src = (ROOT / "tray.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    fn = next((n for n in tree.body
               if isinstance(n, ast.FunctionDef) and n.name == "should_heal"), None)
    check("should_heal 函数存在", fn is not None)
    if fn is None:
        return
    ns = {}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "<should_heal>", "exec"), ns)
    f = ns["should_heal"]
    check("healthz 正常时进程死也不重启", f(6, False, True) is False)
    check("healthz 正常时进程活也不重启", f(20, True, True) is False)
    check("进程死连续 2 轮即重启", f(2, False, False) is True)
    check("进程活连续 2 轮不重启", f(2, True, False) is False)
    check("进程活连续 5 轮不重启", f(5, True, False) is False)
    check("进程活连续 6 轮重启", f(6, True, False) is True)


def test_probe_timeout():
    src = (ROOT / "tray.py").read_text(encoding="utf-8")
    check("状态探测超时常量为 1.5s", "PROBE_TIMEOUT = 1.5" in src)
    check("状态探测点已用放宽超时",
          src.count("port_listening(timeout=PROBE_TIMEOUT)") >= 4,
          "实际 %d 处" % src.count("port_listening(timeout=PROBE_TIMEOUT)"))
    check("启停内部轮询仍用 0.4s", "def port_listening(timeout=0.4)" in src)
    check("自愈前确认 healthz", "health_ok, _ = self.service.health()" in src)
    check("自愈前确认进程存活", "proc.poll() is None" in src)


if __name__ == "__main__":
    test_should_heal()
    test_probe_timeout()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
