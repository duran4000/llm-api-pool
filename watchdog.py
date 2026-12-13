"""托盘看护：由任务计划程序每分钟用 pythonw.exe 调用，完全无控制台窗口。

托盘在则秒退，不在则脱离宿主拉起一个。判活用 Win32 FindWindow 查托盘窗口，
O(1) 且零进程遍历：psutil 逐个开句柄读 cmdline 在本机要 30+ 秒（588 进程），
是 CPU 占用的真正来源。托盘窗口类 LLMApiPoolTray 由 tray.py 注册。
"""
import ctypes
import os
import subprocess
from ctypes import wintypes

PYTHONW = r"C:\Python314\pythonw.exe"
TRAY = r"E:\Opengpt\llm-api-pool\tray.py"
WORKDIR = r"E:\Opengpt\llm-api-pool"
WINDOW_CLASS = "LLMApiPoolTray"


def tray_alive():
    user32 = ctypes.windll.user32
    user32.FindWindowW.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR]
    user32.FindWindowW.restype = wintypes.HWND
    return bool(user32.FindWindowW(WINDOW_CLASS, None))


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
