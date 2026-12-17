"""
zl.exe 进程回收回归测试：服务被强杀时不能留下孤儿 zl.exe。
  - Job Object 主路径：KILL_ON_JOB_CLOSE 标志 + _assign_job 在 Popen 后调用
  - 托盘兜底：stop() 里先按父 PID 回收 zl.exe 再 terminate 服务
  - _child_pids 快照函数实际可枚举直接子进程

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_reap.py
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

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


def test_static():
    zl = (ROOT / "app" / "adapters" / "zhanlu_kilo.py").read_text(encoding="utf-8")
    tray = (ROOT / "tray.py").read_text(encoding="utf-8")
    entry = (ROOT / "app" / "app.py").read_text(encoding="utf-8")
    check("Job Object 标志为 KILL_ON_JOB_CLOSE", "_JOB_KILL_ON_CLOSE = 0x2000" in zl)
    check("适配器有 _assign_job", "def _assign_job" in zl)
    check("Popen 后立即绑定 job",
          "self._assign_job(proc)" in zl and
          zl.index("self._assign_job(proc)") < zl.index("# 从 stdout 抓"))
    check("cleanup 关闭 job 句柄", "CloseHandle(job)" in zl)
    check("有主动回收 _discard_server", "def _discard_server" in zl)
    check("鉴权失败/连接失败都走主动回收", zl.count("self._discard_server()") >= 2)
    check("serve 启动带 ZL_PERMISSION 自动批准（含 edit 放行 write/edit/patch）",
          "AUTO_APPROVE_PERMISSION" in zl and
          '"edit":"allow"' in zl and
          'env["ZL_PERMISSION"] = AUTO_APPROVE_PERMISSION' in zl)
    check("不再用无效的 --settings 通配授权",
          '"--settings", AUTO_APPROVE_SETTINGS' not in zl)
    check("托盘有子进程枚举", "def _child_pids" in tray)
    check("托盘 stop 先回收 zl.exe",
          "zl_children = self._child_pids(me.pid, \"zl.exe\")" in tray and
          tray.index("zl_children = self._child_pids") < tray.index("me.terminate()"))
    # 热重载换池是第三条泄漏路径：atexit 强引用使旧 adapter 的 __del__ 不触发
    check("适配器有 close()", "def close(self):" in zl)
    check("close 注销 atexit 回调", "atexit.unregister(self._cleanup)" in zl)
    check("热重载在 carry_over 后关闭旧池 adapter",
          "dispose()" in entry
          and entry.index("POOL.carry_over(old_pool)") < entry.index("dispose()"))


def test_discard():
    """运行中丢弃 zl.exe 必须真终止，不能只清引用。"""
    from zhanlu_kilo import ZhanluKiloAdapter
    a = ZhanluKiloAdapter("zl", "test", 1, zl_path="nonexistent")

    class FakeProc:
        terminated = 0

        def terminate(self):
            self.terminated += 1

        def wait(self, timeout=None):
            return 0

        def poll(self):
            return 0

        def kill(self):
            pass

    proc = FakeProc()
    a._proc, a._port, a._password, a._auth = proc, 12345, "pw", "Basic x"
    a._discard_server()
    check("discard 终止旧 zl.exe", proc.terminated == 1)
    check("discard 清空端口/鉴权引用",
          a._proc is None and a._port is None and a._auth is None)


def test_close():
    """热重载换池时 close() 必须真回收 zl.exe 并解除 atexit 强引用。"""
    import atexit
    import gc
    import weakref
    from zhanlu_kilo import ZhanluKiloAdapter

    class LiveProc:
        terminated = 0

        def terminate(self):
            self.terminated += 1

        def wait(self, timeout=None):
            return 0

        def poll(self):
            return None  # 仍存活，_cleanup 才会 terminate

        def kill(self):
            pass

    a = ZhanluKiloAdapter("zl-close", "test", 1, zl_path="nonexistent")
    before = atexit._ncallbacks()
    proc = LiveProc()
    a._proc, a._port, a._password, a._auth = proc, 12345, "pw", "Basic x"
    a.close()
    check("close 终止旧 zl.exe", proc.terminated == 1)
    check("close 清空端口/鉴权引用",
          a._proc is None and a._port is None and a._auth is None)
    check("close 注销 atexit 回调", atexit._ncallbacks() == before - 1,
          (before, atexit._ncallbacks()))
    a.close()  # 幂等：重复调用不得抛异常或重复终止
    check("close 可重复调用", proc.terminated == 1)
    ref = weakref.ref(a)
    del a
    gc.collect()
    check("close 后旧 adapter 可被 GC", ref() is None)


def test_runtime():
    import ctypes
    from zhanlu_kilo import ZhanluKiloAdapter, _JOB_EXT_LIMIT, _JOB_KILL_ON_CLOSE, _JOB_EXT_LIMIT_INFO
    if sys.platform != "win32":
        check("Windows 特有测试跳过", True)
        return
    a = ZhanluKiloAdapter("zl", "test", 1, zl_path="nonexistent")
    job = a._ensure_job()
    check("创建 Job Object 成功", bool(job))
    if not job:
        return
    info = _JOB_EXT_LIMIT()
    got = ctypes.c_ulong()
    k32 = ctypes.windll.kernel32
    k32.QueryInformationJobObject.argtypes = [
        ctypes.c_void_p, ctypes.c_uint, ctypes.c_void_p, ctypes.c_uint, ctypes.c_void_p]
    ok = k32.QueryInformationJobObject(
        job, _JOB_EXT_LIMIT_INFO, ctypes.byref(info), ctypes.sizeof(info), ctypes.byref(got))
    check("查询 Job Object 限制成功", bool(ok))
    check("KILL_ON_JOB_CLOSE 已生效",
          bool(info.BasicLimitInformation.LimitFlags & _JOB_KILL_ON_CLOSE),
          hex(info.BasicLimitInformation.LimitFlags))
    a._cleanup()


if __name__ == "__main__":
    test_static()
    test_discard()
    test_close()
    test_runtime()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
