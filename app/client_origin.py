"""
来源进程识别：把连接的对端端口映射成本机进程名。

设计要点
--------
- 只在请求刚进来时调用；此时连接还在，psutil 能看到客户端 socket。
- 「本机」= 回环 + 本机所有网卡地址（含 Tailscale/LAN/IPv6）。用本机非回环
  地址访问自己时也按进程记录，不会误判成外部。
- 枚举本机连接表开销约 1~5ms，用 0.75s TTL 缓存；进程名按 PID 缓存 10s。
- 真正来自其他机器的请求拿不到对端进程，只记录对端 IP。
- psutil 缺失或查询失败一律降级为 "-"，绝不影响主请求。
"""
import ipaddress
import threading
import time

try:
    import psutil  # noqa: F401
except Exception:  # pragma: no cover - 环境缺依赖时静默降级
    psutil = None

UNKNOWN = {"name": "-", "kind": "unknown"}


class OriginResolver:
    def __init__(self, ttl=0.75, proc_ttl=10.0):
        self.ttl = float(ttl)
        self.proc_ttl = float(proc_ttl)
        self.lock = threading.RLock()
        self._table_at = 0.0
        self._peers = {}   # (客户端 IP, 客户端端口) -> (pid, 目标端口)
        self._names = {}   # pid -> (进程名, 缓存时间)
        self._local_at = 0.0
        self._local_ips = {"127.0.0.1", "::1"}

    def _refresh_locked(self, force=False):
        now = time.monotonic()
        if not force and self._table_at and now - self._table_at < self.ttl:
            return
        self._table_at = now
        peers = {}
        if psutil is not None:
            try:
                established = getattr(psutil, "CONN_ESTABLISHED", "ESTABLISHED")
                for conn in psutil.net_connections(kind="inet"):
                    if conn.status != established or not conn.laddr or not conn.raddr:
                        continue
                    # 客户端 socket 的 laddr 才是调用方端口；服务端 socket 的
                    # raddr 虽然也是这个端口，但它的 pid 是我们自己，不能用。
                    key = (self.normalize(conn.laddr.ip), int(conn.laddr.port))
                    peers[key] = (conn.pid, int(conn.raddr.port))
            except Exception:
                pass
        self._peers = peers

    @staticmethod
    def is_loopback(ip):
        try:
            return ipaddress.ip_address(str(ip or "")).is_loopback
        except ValueError:
            return False

    def _refresh_local_locked(self):
        now = time.monotonic()
        if self._local_at and now - self._local_at < 10.0:
            return
        self._local_at = now
        if psutil is None:
            return
        try:
            for addrs in psutil.net_if_addrs().values():
                for addr in addrs:
                    if getattr(addr, "family", None) not in (
                            getattr(psutil, "AF_INET", 2),
                            getattr(psutil, "AF_INET6", 10)):
                        continue
                    value = str(getattr(addr, "address", "") or "").split("%")[0]
                    try:
                        self._local_ips.add(str(ipaddress.ip_address(value)))
                    except ValueError:
                        continue
        except Exception:
            pass

    @staticmethod
    def normalize(ip):
        try:
            return str(ipaddress.ip_address(str(ip or "").split("%")[0]))
        except ValueError:
            return str(ip or "")

    def is_local(self, ip):
        if self.is_loopback(ip):
            return True
        key = self.normalize(ip)
        with self.lock:
            self._refresh_local_locked()
            return key in self._local_ips

    def resolve(self, client_ip, client_port, server_port=0):
        """返回 {"name": 显示名, "kind": process|ip|unknown}。"""
        ip = self.normalize(client_ip)
        port = int(client_port or 0)
        if not self.is_local(ip):
            return {"name": ip or "-", "kind": "ip"}
        if psutil is None or not port:
            return dict(UNKNOWN)
        with self.lock:
            self._refresh_locked()
            entry = self._peers.get((ip, port))
            if not entry or (server_port and entry[1] != int(server_port)):
                # 缓存表是 0.75s 前的快照，新起的连接（尤其短连接/连接池刚建）
                # 不在里面就会误判 unknown。查不到时强制重扫一次，仍没有才算真 unknown。
                # 强制扫描会把 _table_at 推到当前，后续 ttl 内不会重复枚举。
                self._refresh_locked(force=True)
                entry = self._peers.get((ip, port))
                if not entry or (server_port and entry[1] != int(server_port)):
                    return dict(UNKNOWN)
            pid = entry[0]
            if not pid:
                return dict(UNKNOWN)
            cached = self._names.get(pid)
            now = time.monotonic()
            if cached and now - cached[1] < self.proc_ttl:
                name = cached[0]
            else:
                name = "-"
                try:
                    name = psutil.Process(int(pid)).name() or "-"
                except Exception:
                    pass
                self._names[pid] = (name, now)
            if name == "-":
                return dict(UNKNOWN)
            return {"name": name, "kind": "process", "pid": pid}


RESOLVER = OriginResolver()
