"""Windows ProactorEventLoop 补丁：accept 瞬时失败不能关掉监听 socket。

背景（2026-12-29 线上排查）
--------------------------
CPython 3.14 的 `BaseProactorEventLoop._start_serving` 里，只要 AcceptEx 抛
任何 OSError，就 `sock.close()` 把**监听 socket**关掉并退出 accept 循环：

    except OSError as exc:
        if sock.fileno() != -1:
            self.call_exception_handler(...)
            sock.close()

Windows 上客户端连上后立刻 RST（Windows 的 AcceptEx 完成时可能报
`WinError 64 指定的网络名不再可用`，即 ERROR_NETNAME_DELETED）就会走到这里。
结果：进程还活着、端口监听 socket 已死，`/healthz` 全部超时，托盘连续探测
端口不通 → 判定「已停止」→ 自愈重启。线上 2026-12-29 21:47:53 与 22:48:13
两次自愈重启前都有这同一条 `Accept failed on a socket`，已在 E:/Temp 用
「阻塞事件循环 2s + 并发 connect 后 SO_LINGER RST」稳定复现。

修复
----
用 `ResilientProactorEventLoop` 替换默认 proactor loop：
  - 瞬时 accept 错误（客户端 RST 类）只记一条 warning + 指数退避（5ms 起，
    上限 1s）后重新挂 `self._proactor.accept(sock)`，**不关监听 socket**；
  - 非瞬时错误保持原行为（关闭并交给异常处理器）；
  - `accept_coro` 那个后台 task 会以 "Task exception was never retrieved"
    再报一次同样的异常，异常处理器里把它降级成 debug 日志，避免刷屏。

入口靠 uvicorn 的 `--loop win_loop:accept_retry_loop`（所有启动脚本都要带）。
本模块只 import 标准库，不依赖项目其他模块，方便单独测试。
"""
import asyncio
import sys

try:
    from asyncio import exceptions as _aio_exceptions
    from asyncio.log import logger
except Exception:  # pragma: no cover - 极端裁剪环境
    _aio_exceptions = None
    import logging
    logger = logging.getLogger("pool.win_loop")

# AcceptEx 在客户端立刻断开时可能报的错误码：
#   64   ERROR_NETNAME_DELETED       客户端在 accept 完成前 RST（线上实测）
#   232  ERROR_NO_DATA               连接在关闭中
#   121  ERROR_SEM_TIMEOUT           SMB 类瞬时超时
#   1236 ERROR_CONNECTION_ABORTED    被本机网络栈中止
#   10054 WSAECONNRESET              对端重置
TRANSIENT_ACCEPT_WINERRORS = frozenset({64, 121, 232, 1236, 10054})

_RETRY_BASE = 0.002
_RETRY_MAX = 0.05


def is_transient_accept_error(exc):
    """是否是可重挂的瞬时 accept 错误（按 winerror 判，非 Windows 恒 False）。"""
    return getattr(exc, "winerror", None) in TRANSIENT_ACCEPT_WINERRORS


if sys.platform == "win32":  # pragma: no branch
    from asyncio import proactor_events as _pe
    from asyncio import trsock as _trsock

    class ResilientProactorEventLoop(asyncio.ProactorEventLoop):
        """accept 失败不立刻关监听 socket 的 ProactorEventLoop。"""

        def __init__(self, proactor=None):
            super().__init__(proactor)
            self._accept_fail_streak = {}
            self.set_exception_handler(self._handle_exception)

        def _handle_exception(self, loop, context):
            # accept_coro 后台 task 会把同一个瞬时错误再以
            # "Task exception was never retrieved" 抛一遍，降级成 debug。
            exc = context.get("exception")
            msg = context.get("message") or ""
            if (msg == "Task exception was never retrieved"
                    and is_transient_accept_error(exc)):
                fut = context.get("future")
                coro = None
                try:
                    coro = fut.get_coro() if fut is not None else None
                except Exception:
                    coro = None
                name = getattr(coro, "__qualname__", "") or ""
                if "accept_coro" in name:
                    logger.debug("accept 瞬时失败（已被重挂吸收）：%r", exc)
                    return
            loop.default_exception_handler(context)

        def _start_serving(self, protocol_factory, sock,
                           sslcontext=None, server=None, backlog=100,
                           ssl_handshake_timeout=None,
                           ssl_shutdown_timeout=None):
            key = id(sock)

            def loop(f=None):
                try:
                    if f is not None:
                        conn, addr = f.result()
                        self._accept_fail_streak.pop(key, None)
                        if self._debug:
                            logger.debug("%r got a new connection from %r: %r",
                                         server, addr, conn)
                        protocol = protocol_factory()
                        if sslcontext is not None:
                            self._make_ssl_transport(
                                conn, protocol, sslcontext, server_side=True,
                                extra={'peername': addr}, server=server,
                                ssl_handshake_timeout=ssl_handshake_timeout,
                                ssl_shutdown_timeout=ssl_shutdown_timeout)
                        else:
                            self._make_socket_transport(
                                conn, protocol,
                                extra={'peername': addr}, server=server)
                    if self.is_closed():
                        return
                    f = self._proactor.accept(sock)
                except OSError as exc:
                    if sock.fileno() == -1 or self.is_closed():
                        # 监听 socket 已经关了（server.close()），保持原行为退出
                        return
                    if is_transient_accept_error(exc):
                        self._accept_futures.pop(sock.fileno(), None)
                        streak = self._accept_fail_streak.get(key, 0) + 1
                        self._accept_fail_streak[key] = streak
                        delay = min(_RETRY_MAX,
                                    _RETRY_BASE * (2 ** min(streak - 1, 8)))
                        # 只打第一次和第 20/50/100… 次，避免 RST 风暴刷日志
                        if streak == 1 or streak % 20 == 0:
                            logger.warning(
                                "accept 瞬时失败(winerror=%s)第 %d 次，%dms 后重挂监听（不关 socket）",
                                getattr(exc, "winerror", "?"), streak,
                                int(delay * 1000))
                        self.call_later(delay, loop)
                        return
                    self.call_exception_handler({
                        'message': 'Accept failed on a socket',
                        'exception': exc,
                        'socket': _trsock.TransportSocket(sock),
                    })
                    sock.close()
                    return
                except _aio_exceptions.CancelledError:
                    sock.close()
                    return
                else:
                    self._accept_futures[sock.fileno()] = f
                    f.add_done_callback(loop)

            self.call_soon(loop)


def accept_retry_loop():
    """uvicorn --loop 工厂入口：返回带 accept 韧性的 event loop 实例。"""
    if sys.platform == "win32":
        return ResilientProactorEventLoop()
    return asyncio.SelectorEventLoop()
