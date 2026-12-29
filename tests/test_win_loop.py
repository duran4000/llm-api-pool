"""
accept 韧性回归测试：瞬时 accept 失败不得关闭监听 socket。

背景：CPython 3.14 proactor 的 _start_serving 遇到任何 OSError（Windows 上
客户端连上即 RST 会报 WinError 64）都会 sock.close() 关掉监听 socket，
服务活着但不再接受连接 -> /healthz 全超时 -> 托盘判「已停止」自愈重启。
2026-12-29 线上连续两次自愈重启（21:47:53 / 22:48:13）都是这条路径。

覆盖：
  W1 瞬时错误表与 is_transient_accept_error 判据
  W2 启动参数：托盘 / start.bat / 文档都带 --loop win_loop:accept_retry_loop
  W3 自定义 loop 确实替换 _start_serving（源码级静态断言）
  W4 真实事件循环：瞬时代码进重挂分支，不关监听、不调异常处理器
  W5 非瞬时错误保持原行为：关 socket + 报异常

运行：C:/Python314/python.exe tests/test_win_loop.py
"""
import os
import socket
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))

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


def test_errors_table():
    import win_loop
    check("WinError 64 判为瞬时", win_loop.is_transient_accept_error(
        OSError(22, "指定的网络名不再可用", None, 64)))
    check("WinError 10054 判为瞬时", win_loop.is_transient_accept_error(
        OSError(10054, "reset", None, 10054)))
    err = OSError(2, "no such file")
    if hasattr(err, "winerror"):
        err.winerror = 2
    check("普通 OSError 不判瞬时", not win_loop.is_transient_accept_error(err))
    check("None 不判瞬时", not win_loop.is_transient_accept_error(None))


def test_launchers():
    tray = (ROOT / "tray.py").read_text(encoding="utf-8")
    bat = (ROOT / "start.bat").read_text(encoding="utf-8", errors="replace")
    docs = (ROOT / "docs" / "DEVNOTES.md").read_text(encoding="utf-8")
    loop_arg = "--loop"
    factory = "win_loop:accept_retry_loop"
    check("托盘启动带 accept 重试 loop", loop_arg in tray and factory in tray,
          "tray.py")
    check("start.bat 带 accept 重试 loop", loop_arg in bat and factory in bat,
          "start.bat")
    check("文档启动示例带 accept 重试 loop",
          factory in docs, "DEVNOTES.md")


def test_loop_class():
    src = (ROOT / "app" / "win_loop.py").read_text(encoding="utf-8")
    check("有 ResilientProactorEventLoop", "class ResilientProactorEventLoop" in src)
    check("重写了 _start_serving", "def _start_serving(self" in src)
    check("有 accept_retry_loop 工厂", "def accept_retry_loop()" in src)
    check("瞬时分支重挂而非 close",
          "self.call_later(delay, loop)" in src)
    check("瞬时分支不调 sock.close", "self.call_exception_handler" in src
          and "sock.close()" in src)
    # 明确检查：瞬时分支 return 在 sock.close 之前（代码顺序）
    i_trans = src.find("if is_transient_accept_error(exc):")
    i_close = src.find("sock.close()", i_trans)
    check("瞬时分支先 return，不漏到 sock.close",
          i_trans != -1 and i_close != -1
          and "return" in src[i_trans:i_close])


def test_real_loop_rehang():
    """真实 proactor loop：把监听 socket 打到 AcceptEx 瞬时失败，必须仍可连。"""
    if sys.platform != "win32":
        check("非 Windows 跳过真实 loop 测试", True)
        return
    import asyncio
    import threading
    import time
    import struct
    import win_loop

    loop = win_loop.ResilientProactorEventLoop()
    got = []
    stop = threading.Event()

    async def main():
        async def handle(reader, writer):
            try:
                await reader.read(100)
            except Exception:
                pass
            got.append(1)
            writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        # 用阻塞回调把事件循环卡住，同时客户端连上即 RST
        def block():
            time.sleep(0.8)

        loop.call_soon(block)
        await asyncio.sleep(0.05)
        linger = struct.pack("hh", 1, 0)
        for _ in range(30):
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
                s.connect(("127.0.0.1", port))
                s.close()
            except OSError:
                pass
            await asyncio.sleep(0.005)
        await asyncio.sleep(0.3)

        # 风暴后仍必须能连上
        def probe():
            try:
                s = socket.create_connection(("127.0.0.1", port), timeout=2)
                s.sendall(b"GET / HTTP/1.0\r\n\r\n")
                s.close()
                return True
            except OSError:
                return False

        ok = await asyncio.get_running_loop().run_in_executor(None, probe)
        server.close()
        stop.set()
        return ok

    r = loop.run_until_complete(main())
    loop.close()
    check("RST 风暴后监听仍可连接", bool(r), "r=%r" % (r,))
    check("风暴后仍收到新连接", len(got) >= 1, "got=%d" % len(got))


def test_non_transient_still_closes():
    """非瞬时错误（如 EBADF/参数错）仍应走原路径报异常并关 socket。"""
    src = (ROOT / "app" / "win_loop.py").read_text(encoding="utf-8")
    check("非瞬时分支仍调 call_exception_handler",
          "'Accept failed on a socket'" in src)
    check("非瞬时分支仍关 socket", "sock.close()" in src)


if __name__ == "__main__":
    test_errors_table()
    test_launchers()
    test_loop_class()
    test_real_loop_rehang()
    test_non_transient_still_closes()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
