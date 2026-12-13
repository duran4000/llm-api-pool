"""托盘看护：由任务计划程序每分钟用 pythonw.exe 调用，完全无控制台窗口。

相比 watchdog.ps1（powershell.exe 每次启动会闪现终端框），pythonw.exe 是
GUI 子系统程序，不会创建控制台。托盘在则退出，不在则脱离宿主拉起一个。
"""
import os
import subprocess
import sys

try:
    import psutil
except ImportError:
    sys.exit(1)

PYTHONW = r"C:\Python314\pythonw.exe"
TRAY = r"E:\Opengpt\llm-api-pool\tray.py"
WORKDIR = r"E:\Opengpt\llm-api-pool"


def tray_alive():
    for p in psutil.process_iter(["name", "cmdline"]):
        try:
            if (p.info["name"] or "").lower() != "pythonw.exe":
                continue
            cmd = " ".join(p.info["cmdline"] or [])
            if "tray.py" in cmd and "watchdog" not in cmd:
                return True
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return False


def main():
    if tray_alive():
        return
    if not os.path.isfile(PYTHONW) or not os.path.isfile(TRAY):
        return
    flags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(
        subprocess, "CREATE_NEW_PROCESS_GROUP", 0
    )
    subprocess.Popen(
        [PYTHONW, TRAY],
        cwd=WORKDIR,
        creationflags=flags,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
    )


if __name__ == "__main__":
    main()
