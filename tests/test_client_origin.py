"""
来源进程识别单元测试：本机地址查进程名，外部只记 IP，失败静默降级。
运行：C:/Python314/python.exe tests/test_client_origin.py
"""
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))

import client_origin as co  # noqa: E402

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


class FakeProcess:
    def name(self):
        return "curl.exe"


class FakePsutil:
    AF_INET = 2
    AF_INET6 = 10
    CONN_ESTABLISHED = "ESTABLISHED"

    def __init__(self, conns):
        self.conns = conns
        self.calls = 0

    def net_connections(self, kind):
        self.calls += 1
        return self.conns

    def net_if_addrs(self):
        return {
            "lo": [SimpleNamespace(family=2, address="127.0.0.1"),
                   SimpleNamespace(family=10, address="::1")],
            "eth0": [SimpleNamespace(family=2, address="192.168.1.10")],
        }

    def Process(self, pid):
        return FakeProcess()


def conn(local_ip, local_port, remote_port, pid=4242):
    return SimpleNamespace(
        status="ESTABLISHED", pid=pid,
        laddr=SimpleNamespace(ip=local_ip, port=local_port),
        raddr=SimpleNamespace(ip=local_ip, port=remote_port))


def test_external_and_loopback():
    real = co.psutil
    co.psutil = FakePsutil([])
    try:
        check("外部公网地址按 IP 记录",
              co.OriginResolver().resolve("8.8.8.8", 1234, 8090)
              == {"name": "8.8.8.8", "kind": "ip"})
        check("非本机内网地址按 IP 记录",
              co.OriginResolver().resolve("100.64.0.2", 1234, 8090)
              == {"name": "100.64.0.2", "kind": "ip"})
        check("回环判定", co.OriginResolver.is_loopback("::1")
              and co.OriginResolver.is_loopback("127.0.0.1")
              and not co.OriginResolver.is_loopback("8.8.8.8"))
    finally:
        co.psutil = real


def test_process_lookup_and_cache():
    real = co.psutil
    fake = FakePsutil([conn("127.0.0.1", 54321, 8090),
                       conn("192.168.1.10", 54322, 8090)])
    co.psutil = fake
    try:
        resolver = co.OriginResolver(ttl=60)
        got = resolver.resolve("127.0.0.1", 54321, 8090)
        check("回环请求解析出进程名",
              got == {"name": "curl.exe", "kind": "process", "pid": 4242}, got)
        lan = resolver.resolve("192.168.1.10", 54322, 8090)
        check("本机非回环地址也解析出进程名",
              lan == {"name": "curl.exe", "kind": "process", "pid": 4242}, lan)
        check("目标端口不匹配时不误认",
              resolver.resolve("127.0.0.1", 54321, 9999)["kind"] == "unknown")
        before = fake.calls
        resolver.resolve("127.0.0.1", 54321, 8090)
        check("连接表命中缓存不重复枚举", fake.calls == before, fake.calls)
        check("未登记端口返回 unknown",
              resolver.resolve("127.0.0.1", 55555, 8090)["kind"] == "unknown")
    finally:
        co.psutil = real


def test_force_refresh_on_cache_miss():
    """TTL 快照里查不到的新连接，要强制重扫一次，而不是直接判 unknown。

    复现: 20:09:59 那条 coding-plan 记录 caller='-'，同一时刻相邻请求
    都识别出了 Trae CN.exe。原因是 0.75s 快照里没有新连接端口，
    旧逻辑查不到就返回 unknown。"""
    real = co.psutil
    fake = FakePsutil([])
    co.psutil = fake
    try:
        resolver = co.OriginResolver(ttl=60)
        first = resolver.resolve("127.0.0.1", 54321, 8090)
        check("首查未命中且连接表为空时仍 unknown",
              first == {"name": "-", "kind": "unknown"}, first)
        # 连接此时才出现（真实场景：请求刚进来、连接刚建立）
        fake.conns.append(conn("127.0.0.1", 54321, 8090))
        got = resolver.resolve("127.0.0.1", 54321, 8090)
        check("TTL 内新连接强制重扫后命中进程名",
              got == {"name": "curl.exe", "kind": "process", "pid": 4242}, got)
        before = fake.calls
        resolver.resolve("127.0.0.1", 54321, 8090)
        check("命中后仍走缓存不重复枚举", fake.calls == before, fake.calls)
        check("强制重扫后仍不误认别的端口",
              resolver.resolve("127.0.0.1", 55555, 8090)["kind"] == "unknown")
    finally:
        co.psutil = real


def test_missing_psutil():
    real = co.psutil
    co.psutil = None
    try:
        r = co.OriginResolver().resolve("127.0.0.1", 54321, 8090)
        check("缺少 psutil 时静默降级", r == {"name": "-", "kind": "unknown"}, r)
    finally:
        co.psutil = real


if __name__ == "__main__":
    test_external_and_loopback()
    test_process_lookup_and_cache()
    test_force_refresh_on_cache_miss()
    test_missing_psutil()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
