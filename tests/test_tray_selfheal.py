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
    # 原来 4 处：explorer 变更那处改走 _readd_icon()（用缓存的 _last_tip，不重复探测），
    # 刷新循环下一轮仍会用放宽超时补一次状态，所以阈值改为 3。
    check("状态探测点已用放宽超时",
          src.count("port_listening(timeout=PROBE_TIMEOUT)") >= 3,
          "实际 %d 处" % src.count("port_listening(timeout=PROBE_TIMEOUT)"))
    check("启停内部轮询仍用 0.4s", "def port_listening(timeout=0.4)" in src)
    check("自愈前确认 healthz", "health_ok, _ = self.service.health()" in src)
    check("自愈前确认进程存活", "proc.poll() is None" in src)
    # 2026-12-30：端口探测偶发假阴性不得把图标打成「已停止」，判活改以 healthz 为准
    check("判活以 healthz 为准",
          "ok, _ = self.health()\n        if ok:\n            return \"运行中\"" in src
          and "health_ok, _ = self.service.health()\n                port_ok = "
              "self.service.port_listening(timeout=PROBE_TIMEOUT)" in src)


def test_icon_readd():
    """2026-12-22 托盘图标丢失：explorer 重启后重注册失效，之后没人补。

    根因两条：① `_explorer_pid()` 取快照里第一个 explorer.exe，多 explorer
    并存时拿到不是 shell 的那个（19:50 后 15108 与真 shell 444340 并存），
    真 shell 再变也检测不到；② 只靠 PID 变化触发重注册，NIM_ADD 失败又
    不看返回值，一次没注册上就永久消失。
    """
    src = (ROOT / "tray.py").read_text(encoding="utf-8")
    check("有 _icon_present 探测（Shell_NotifyIconGetRect）",
          "def _icon_present(self)" in src and "Shell_NotifyIconGetRect" in src)
    check("有 _readd_icon", "def _readd_icon(self)" in src)
    check("_add_icon 检查返回值并在失败时先删再加",
          "if not ok:" in src and "NIM_DELETE, ctypes.byref(nid)" in src
          and "return bool(ok)" in src)
    check("_explorer_pid 优先用 Shell_TrayWnd 宿主",
          'FindWindowW("Shell_TrayWnd"' in src)
    check("快照扫描降级为兜底", "def _first_explorer_pid(self)" in src)
    check("收到 TaskbarCreated 重新注册",
          "RegisterWindowMessageW(\"TaskbarCreated\")" in src
          and "if self._taskbar_msg and msg == self._taskbar_msg:" in src)
    check("刷新循环每轮校验图标仍在",
          "if self.hwnd and not self._icon_present():" in src
          and "icon_miss >= 2" in src)


if __name__ == "__main__":
    test_should_heal()
    test_probe_timeout()
    test_icon_readd()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
