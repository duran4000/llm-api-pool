#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
LLM API Pool - 系统托盘控制器
==============================
在系统托盘常驻一个小图标（字母 L，绿/红/黄表示服务状态），管理 uvicorn
后台服务。托盘用 ctypes 调 Win32 API，图标优先用 Pillow 渲染真实字母 L
（无 Pillow 时回退纯标准库几何绘制）。

托盘菜单：
  - 状态：运行中 / 已停止（字母 L 图标，绿/红/黄表示状态）
  - 打开管理面板（浏览器打开 /admin，仅本机）
  - 打开日志目录
  - 开机自启动（勾选开关，HKCU Run 键）
  - 重启服务
  - 退出（同时停止服务）

服务本体：uvicorn app:app --app-dir app（config.json 里的 host/port，默认
127.0.0.1:8090），以后台子进程方式运行，无控制台窗口。

参考：deepseek2api/tray.py（字母 D）与 mobilework-model-bridge/tray.py（字母 M）
"""
import ctypes
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import webbrowser
from ctypes import wintypes

try:
    import winreg
except ImportError:
    winreg = None

# ---------------------------------------------------------------- 路径与配置
HERE = os.path.dirname(os.path.abspath(__file__))
TRAY_PY = os.path.abspath(__file__)
APP_DIR = os.path.join(HERE, "app")
sys.path.insert(0, APP_DIR)
from config_paths import logs_dir, resolve_config_path  # noqa: E402

# 托盘与服务共用同一路径解析：用户目录优先，旧项目目录只作兼容来源。
CONFIG_PATH, CONFIG_MIGRATE_NOTE = resolve_config_path(HERE)
if CONFIG_MIGRATE_NOTE:
    print("[INFO] " + CONFIG_MIGRATE_NOTE)

APP_NAME = "LLMApiPool"

# 运行服务的解释器：优先独立的 C:\Python314（不随 WorkBuddy 环境变化）
def resolve_pythonw():
    candidates = [
        r"C:\Python314\pythonw.exe",
        os.path.join(os.path.dirname(sys.executable), "pythonw.exe"),
        sys.executable,
    ]
    for p in candidates:
        if p and os.path.isfile(p):
            return p
    return sys.executable


def read_host_port():
    """从 config.json 读 host/port（管理页可能改配置，重启服务前要重新读）。"""
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            import json
            c = json.load(f)
        return c.get("host", "127.0.0.1"), int(c.get("port", 8090))
    except Exception:
        return "127.0.0.1", 8090


BRIDGE_HOST, BRIDGE_PORT = read_host_port()


def _client_host(host):
    """监听地址 0.0.0.0/:: 不能直接当客户端目标，统一回环访问。"""
    return "127.0.0.1" if host in ("0.0.0.0", "::", "") else host


HEALTH_URL = "http://%s:%d/healthz" % (_client_host(BRIDGE_HOST), BRIDGE_PORT)
ADMIN_URL = "http://%s:%d/admin" % (_client_host(BRIDGE_HOST), BRIDGE_PORT)
# 状态探测超时：0.4s 在系统繁忙时会假阴性（2026-12-14 13:01 曾据此误杀活进程）。
# 放宽到 1.5s；start/stop 内部快速轮询仍用 0.4s，避免拉长启停等待。
PROBE_TIMEOUT = 1.5

LOG_DIR = str(logs_dir())
ERR_PATH = os.path.join(LOG_DIR, "pool.err.log")
# 老布局的访问日志：用户已要求清理，但服务运行时 Windows 不允许删除；
# 托盘重启时旧进程已停，在这里删掉（仅当日志目录确实已迁到用户目录）。
LEGACY_POOL_LOG = os.path.join(HERE, "logs", "pool.log")
TRAY_LOG = os.path.join(HERE, "tray.log")


def log(msg):
    line = "%s %s\n" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    try:
        with open(TRAY_LOG, "a", encoding="utf-8") as f:
            f.write(line)
    except OSError:
        pass


# ---------------------------------------------------------------- 开机自启
RUN_KEY = r"Software\Microsoft\Windows\CurrentVersion\Run"


def autostart_enabled():
    if winreg is None:
        return False
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, RUN_KEY) as k:
            val, _ = winreg.QueryValueEx(k, APP_NAME)
            return bool(val)
    except FileNotFoundError:
        return False
    except Exception:
        return False


def set_autostart(enable):
    """开关开机自启。写入注册表 Run 项，静默启动托盘。"""
    if winreg is None:
        return False, "当前系统不支持注册表"
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, RUN_KEY, 0,
                            winreg.KEY_SET_VALUE) as k:
            if enable:
                pyw = resolve_pythonw()
                cmd = '"%s" "%s"' % (pyw, TRAY_PY)
                winreg.SetValueEx(k, APP_NAME, 0, winreg.REG_SZ, cmd)
                return True, "已开启开机自启"
            else:
                try:
                    winreg.DeleteValue(k, APP_NAME)
                except FileNotFoundError:
                    pass
                return True, "已关闭开机自启"
    except Exception as exc:
        return False, "设置失败：%s" % exc


# ---------------------------------------------------------------- 服务管理
def should_heal(down_streak, proc_alive, health_ok):
    """端口连续不通时是否触发自愈重启。

    healthz 还正常 → 端口探测假阴性，绝不重启；
    进程还活着 → 多观察几轮（约 18 秒），避免繁忙/瞬时卡顿误杀活服务；
    进程已死 → 连续 2 轮（约 6 秒）即重启，保持原有恢复速度。
    """
    if health_ok:
        return False
    return down_streak >= (6 if proc_alive else 2)


class BridgeService:
    def __init__(self):
        self.proc = None
        self.lock = threading.Lock()

    @staticmethod
    def port_listening(timeout=0.4):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(timeout)
        try:
            # BRIDGE_HOST 是监听地址，可能是 0.0.0.0 —— 它不能当客户端目标
            # （Windows connect_ex 会返回 10049），必须和 HEALTH_URL/ADMIN_URL
            # 一样归一到回环，否则服务在跑也被判成「已停止」。
            return s.connect_ex((_client_host(BRIDGE_HOST), BRIDGE_PORT)) == 0
        finally:
            s.close()

    @staticmethod
    def health(timeout=2.5):
        import urllib.error
        import urllib.request
        try:
            with urllib.request.urlopen(HEALTH_URL, timeout=timeout) as r:
                return True, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            return False, "HTTP %s" % exc.code
        except Exception as exc:
            return False, str(exc)

    def status_text(self):
        # 判活以 healthz 为准：healthz 正常即服务可用，端口探测偶发 1.5s
        # 假阴性（事件循环繁忙/accept 重挂窗口）不得把图标打成「已停止」。
        ok, _ = self.health()
        if ok:
            return "运行中"
        return ("已停止" if not self.port_listening(timeout=PROBE_TIMEOUT)
                else "运行中（异常）")

    def _launch_cmd(self):
        host, port = read_host_port()
        global BRIDGE_HOST, BRIDGE_PORT, HEALTH_URL, ADMIN_URL
        BRIDGE_HOST, BRIDGE_PORT = host, port
        HEALTH_URL = "http://%s:%d/healthz" % (_client_host(host), port)
        ADMIN_URL = "http://%s:%d/admin" % (_client_host(host), port)
        py = resolve_pythonw()
        # --no-proxy-headers 必须保留：uvicorn 默认信任来自回环的 X-Forwarded-For，
        # 会把 request.client.host 改成客户端自带的假 IP（trae-cn 的 AhaNet 就带），
        # 导致网段白名单把本地请求判成外部 -> 404，业务日志也记不到。
        # --no-access-log：pool.log 里 93% 是 /healthz 与 /admin/api/overview 轮询，
        # 业务请求明细已在 logs/recent_requests.json（固定 200 条），无需重复记。
        # --loop win_loop:accept_retry_loop：CPython 的 proactor 在 AcceptEx
        # 瞬时失败(客户端连上即 RST，WinError 64)时会直接关监听 socket -> 端口
        # 还占着但不再 accept，/healthz 全超时，托盘判「已停止」自愈重启。
        # 该自定义 loop 只重挂 accept，不关 socket。缺了它线上会莫名自愈重启。
        return [py, "-u", "-m", "uvicorn",
                "app:app", "--host", host, "--port", str(port),
                "--app-dir", APP_DIR, "--log-level", "info",
                "--no-access-log", "--no-proxy-headers",
                "--loop", "win_loop:accept_retry_loop"]

    def start(self):
        with self.lock:
            if self.port_listening():
                return True, "已在运行"
            if not os.path.isdir(APP_DIR) or not os.path.isfile(os.path.join(APP_DIR, "app.py")):
                return False, "找不到 app/app.py"
            os.makedirs(LOG_DIR, exist_ok=True)
            # 删旧 pool.log：此时旧进程已停；若日志目录仍是项目目录就不动它。
            if (os.path.normcase(os.path.abspath(LEGACY_POOL_LOG))
                    != os.path.normcase(os.path.abspath(LOG_DIR))
                    and os.path.isfile(LEGACY_POOL_LOG)):
                try:
                    os.unlink(LEGACY_POOL_LOG)
                    log("已清理旧 pool.log")
                except OSError as exc:
                    log("旧 pool.log 清理失败：%s" % exc)
            creationflags = 0
            creationflags |= getattr(subprocess, "CREATE_NO_WINDOW", 0)
            creationflags |= getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            # 访问日志已禁用，stdout 没有内容；应用日志继续走 stderr -> pool.err.log。
            try:
                fout = subprocess.DEVNULL
                ferr = open(ERR_PATH, "a", encoding="utf-8")
            except OSError:
                fout = ferr = subprocess.DEVNULL
            try:
                self.proc = subprocess.Popen(
                    self._launch_cmd(), cwd=HERE,
                    stdout=fout, stderr=ferr,
                    creationflags=creationflags, close_fds=True,
                )
            except OSError as exc:
                return False, "启动失败：%s" % exc
            for _ in range(60):
                if self.port_listening():
                    log("start: 服务就绪 pid=%s" % self.proc.pid)
                    return True, "已启动"
                if self.proc.poll() is not None:
                    tail = ""
                    try:
                        with open(ERR_PATH, "r", encoding="utf-8") as f:
                            lines = f.read().splitlines()
                        tail = lines[-3:][-1][:200] if lines else ""
                    except Exception:
                        pass
                    return False, "进程已退出：%s" % tail
                time.sleep(0.3)
            return False, "启动超时"

    @staticmethod
    def _child_pids(parent_pid, exe_name):
        """Toolhelp32 快照：取指定父进程名下直接子进程 PID（纯 ctypes，零额外进程）。

        Job Object 是主回收路径；这里是兜底——若服务进程已在别人的 job 里导致
        AssignProcessToJobObject 失败，托盘 stop 时仍能回收它自起的 zl.exe。
        """
        TH32CS_SNAPPROCESS = 0x2
        INVALID_HANDLE_VALUE = -1

        class PROCESSENTRY32W(ctypes.Structure):
            _fields_ = [
                ("dwSize", wintypes.DWORD),
                ("cntUsage", wintypes.DWORD),
                ("th32ProcessID", wintypes.DWORD),
                ("th32DefaultHeapID", ctypes.POINTER(ctypes.c_ulong)),
                ("th32ModuleID", wintypes.DWORD),
                ("cntThreads", wintypes.DWORD),
                ("th32ParentProcessID", wintypes.DWORD),
                ("pcPriClassBase", ctypes.c_long),
                ("dwFlags", wintypes.DWORD),
                ("szExeFile", wintypes.WCHAR * 260),
            ]

        kernel32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
        kernel32.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
        kernel32.Process32FirstW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
        kernel32.Process32FirstW.restype = wintypes.BOOL
        kernel32.Process32NextW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
        kernel32.Process32NextW.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        h = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
        if h == INVALID_HANDLE_VALUE:
            return []
        out = []
        try:
            pe = PROCESSENTRY32W()
            pe.dwSize = ctypes.sizeof(PROCESSENTRY32W)
            if not kernel32.Process32FirstW(h, ctypes.byref(pe)):
                return []
            while True:
                if (pe.th32ParentProcessID == parent_pid
                        and pe.szExeFile.lower() == exe_name.lower()):
                    out.append(pe.th32ProcessID)
                if not kernel32.Process32NextW(h, ctypes.byref(pe)):
                    break
        finally:
            kernel32.CloseHandle(h)
        return out

    def stop(self):
        with self.lock:
            me = self.proc
            self.proc = None
            if me and me.poll() is None:
                # 先回收服务自起的 zl.exe：Job Object 主路径失效时的兜底。
                zl_children = self._child_pids(me.pid, "zl.exe")
                for pid in zl_children:
                    try:
                        subprocess.run(
                            ["taskkill", "/PID", str(pid), "/F"],
                            capture_output=True,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                        )
                        log("stop: 已回收 zl.exe 子进程 pid=%s" % pid)
                    except Exception as exc:
                        log("stop: 回收 zl.exe 失败 %r" % exc)
                try:
                    me.terminate()
                    try:
                        me.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        me.kill()
                    log("stop: 已终止子进程 pid=%s" % me.pid)
                except Exception as exc:
                    log("stop: 终止失败 %r" % exc)
            if self.port_listening():
                pid = self._pid_on_port()
                if pid:
                    try:
                        subprocess.run(
                            ["taskkill", "/PID", str(pid), "/F"],
                            capture_output=True,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                        )
                        log("stop: 已结束占用端口进程 pid=%s" % pid)
                    except Exception as exc:
                        log("stop: taskkill 失败 %r" % exc)
            for _ in range(30):
                if not self.port_listening():
                    return True, "已停止"
                time.sleep(0.2)
            return False, "停止超时"

    def restart(self):
        log("restart: 开始")
        self.stop()
        time.sleep(0.4)
        ok, msg = self.start()
        log("restart: %s (%s)" % (ok, msg))
        return ok, msg

    @staticmethod
    def _pid_on_port():
        host, port = read_host_port()
        try:
            out = subprocess.run(
                ["netstat", "-ano", "-p", "TCP"], capture_output=True, text=True,
                encoding="utf-8", errors="replace",
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            ).stdout or ""
        except Exception:
            return None
        needle = "%s:%d" % (host, port)
        for line in out.splitlines():
            parts = line.split()
            if len(parts) >= 5 and needle in parts[1] and parts[3].upper() == "LISTENING":
                try:
                    return int(parts[4])
                except ValueError:
                    continue
        return None


# ---------------------------------------------------------------- Win32 接口
user32 = ctypes.windll.user32
shell32 = ctypes.windll.shell32
kernel32 = ctypes.windll.kernel32

WM_APP = 0x8000
WM_TRAYICON = WM_APP + 1
WM_DESTROY = 0x0002
WM_RBUTTONUP = 0x0205
WM_LBUTTONDBLCLK = 0x0203

NIM_ADD, NIM_MODIFY, NIM_DELETE = 0, 1, 2
NIF_MESSAGE, NIF_ICON, NIF_TIP, NIF_INFO = 1, 2, 4, 16
IMAGE_ICON, IMAGE_BITMAP, LR_LOADFROMFILE = 1, 0, 16
MF_STRING, MF_SEPARATOR, MF_GRAYED, MF_CHECKED = 0, 0x800, 1, 8
MF_OWNERDRAW = 0x100
MIIM_BITMAP = 0x80
WM_DRAWITEM = 0x002B
ODS_SELECTED = 0x1
COLOR_MENU, COLOR_HIGHLIGHT, COLOR_HIGHLIGHTTEXT = 4, 13, 14
DT_LEFT, DT_VCENTER, DT_SINGLELINE = 0, 0x4, 0x20
TRANSPARENT = 1
TPM_RIGHTBUTTON, TPM_RETURNCMD, TPM_NONOTIFY = 0x2, 0x100, 0x80
IDI_APPLICATION = 32512

CMD_STATUS = 1001
CMD_ADMIN = 1002
CMD_LOG = 1003
CMD_AUTOSTART = 1004
CMD_RESTART = 1005
CMD_EXIT = 1006


class NOTIFYICONDATA(ctypes.Structure):
    _fields_ = [
        ("cbSize", wintypes.DWORD), ("hWnd", wintypes.HWND), ("uID", wintypes.UINT),
        ("uFlags", wintypes.UINT), ("uCallbackMessage", wintypes.UINT),
        ("hIcon", wintypes.HICON), ("szTip", wintypes.WCHAR * 128),
        ("dwState", wintypes.DWORD), ("dwStateMask", wintypes.DWORD),
        ("szInfo", wintypes.WCHAR * 256), ("uVersion", wintypes.UINT),
        ("szInfoTitle", wintypes.WCHAR * 64), ("dwInfoFlags", wintypes.DWORD),
    ]


class NOTIFYICONIDENTIFIER(ctypes.Structure):
    """Shell_NotifyIconGetRect 的入参（图标还在不在通知区，靠它判断）。"""
    _fields_ = [
        ("cbSize", wintypes.DWORD), ("hWnd", wintypes.HWND), ("uID", wintypes.UINT),
        ("guidItem", ctypes.c_byte * 16),
    ]


WNDPROC = ctypes.WINFUNCTYPE(
    ctypes.c_ssize_t, wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM)


class WNDCLASS(ctypes.Structure):
    _fields_ = [
        ("style", wintypes.UINT), ("lpfnWndProc", WNDPROC),
        ("cbClsExtra", ctypes.c_int), ("cbWndExtra", ctypes.c_int),
        ("hInstance", wintypes.HINSTANCE), ("hIcon", wintypes.HICON),
        ("hCursor", wintypes.HANDLE), ("hbrBackground", wintypes.HBRUSH),
        ("lpszMenuName", wintypes.LPCWSTR), ("lpszClassName", wintypes.LPCWSTR),
    ]


class POINT(ctypes.Structure):
    _fields_ = [("x", wintypes.LONG), ("y", wintypes.LONG)]


class MENUITEMINFO(ctypes.Structure):
    _fields_ = [
        ("cbSize", wintypes.UINT), ("fMask", wintypes.UINT),
        ("fType", wintypes.UINT), ("fState", wintypes.UINT), ("wID", wintypes.UINT),
        ("hSubMenu", wintypes.HMENU), ("hbmpChecked", wintypes.HBITMAP),
        ("hbmpUnchecked", wintypes.HBITMAP), ("dwItemData", ctypes.c_size_t),
        ("dwTypeData", wintypes.LPWSTR), ("cch", wintypes.UINT),
        ("hbmpItem", wintypes.HBITMAP),
    ]


user32.SetMenuItemInfoW.argtypes = [wintypes.HMENU, wintypes.UINT, wintypes.BOOL,
                                    ctypes.POINTER(MENUITEMINFO)]
user32.SetMenuItemInfoW.restype = wintypes.BOOL


class DRAWITEMSTRUCT(ctypes.Structure):
    _fields_ = [
        ("CtlType", wintypes.UINT), ("CtlID", wintypes.UINT),
        ("itemID", wintypes.UINT), ("itemAction", wintypes.UINT),
        ("itemState", wintypes.UINT), ("hwndItem", wintypes.HWND),
        ("hDC", wintypes.HDC), ("rcItem", wintypes.RECT),
        ("itemData", ctypes.c_size_t),
    ]


gdi32 = ctypes.windll.gdi32
gdi32.CreateSolidBrush.argtypes = [wintypes.DWORD]
gdi32.CreateSolidBrush.restype = wintypes.HBRUSH
user32.GetSysColor.argtypes = [ctypes.c_int]
user32.GetSysColor.restype = wintypes.DWORD
gdi32.SetTextColor.argtypes = [wintypes.HDC, wintypes.DWORD]
gdi32.SetTextColor.restype = wintypes.DWORD
gdi32.SetBkMode.argtypes = [wintypes.HDC, ctypes.c_int]
gdi32.SetBkMode.restype = ctypes.c_int
user32.FillRect.argtypes = [wintypes.HDC, ctypes.POINTER(wintypes.RECT), wintypes.HBRUSH]
user32.FillRect.restype = ctypes.c_int
gdi32.DeleteObject.argtypes = [wintypes.HANDLE]
gdi32.DeleteObject.restype = wintypes.BOOL
gdi32.SelectObject.argtypes = [wintypes.HDC, wintypes.HGDIOBJ]
gdi32.SelectObject.restype = wintypes.HGDIOBJ
user32.DrawTextW.argtypes = [wintypes.HDC, wintypes.LPCWSTR, ctypes.c_int,
                             ctypes.POINTER(wintypes.RECT), wintypes.UINT]
user32.DrawTextW.restype = ctypes.c_int
gdi32.Ellipse.argtypes = [wintypes.HDC, ctypes.c_int, ctypes.c_int,
                          ctypes.c_int, ctypes.c_int]
gdi32.Ellipse.restype = wintypes.BOOL
user32.DefWindowProcW.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
user32.DefWindowProcW.restype = ctypes.c_ssize_t
user32.CreateWindowExW.restype = wintypes.HWND
user32.CreateWindowExW.argtypes = [
    wintypes.DWORD, wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD,
    ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
    wintypes.HWND, wintypes.HMENU, wintypes.HINSTANCE, wintypes.LPVOID,
]
user32.RegisterClassW.restype = wintypes.ATOM
user32.RegisterClassW.argtypes = [ctypes.POINTER(WNDCLASS)]
user32.LoadImageW.restype = wintypes.HANDLE
user32.LoadIconW.restype = wintypes.HICON
user32.LoadIconW.argtypes = [wintypes.HINSTANCE, wintypes.LPCWSTR]
user32.TrackPopupMenu.restype = wintypes.UINT
user32.TrackPopupMenu.argtypes = [
    wintypes.HMENU, wintypes.UINT, ctypes.c_int, ctypes.c_int,
    ctypes.c_int, wintypes.HWND, wintypes.LPVOID,
]
user32.CreatePopupMenu.restype = wintypes.HMENU
user32.AppendMenuW.argtypes = [wintypes.HMENU, wintypes.UINT, ctypes.c_size_t, wintypes.LPCWSTR]
user32.DestroyMenu.argtypes = [wintypes.HMENU]
user32.GetCursorPos.argtypes = [ctypes.POINTER(POINT)]
user32.SetForegroundWindow.argtypes = [wintypes.HWND]
shell32.Shell_NotifyIconW.restype = wintypes.BOOL
shell32.Shell_NotifyIconW.argtypes = [wintypes.DWORD, ctypes.POINTER(NOTIFYICONDATA)]
shell32.Shell_NotifyIconGetRect.restype = ctypes.c_long
shell32.Shell_NotifyIconGetRect.argtypes = [
    ctypes.POINTER(NOTIFYICONIDENTIFIER), ctypes.POINTER(wintypes.RECT)]
user32.FindWindowW.restype = wintypes.HWND
user32.FindWindowW.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR]
user32.GetWindowThreadProcessId.argtypes = [wintypes.HWND, ctypes.POINTER(wintypes.DWORD)]
user32.RegisterWindowMessageW.restype = wintypes.UINT
user32.RegisterWindowMessageW.argtypes = [wintypes.LPCWSTR]
kernel32.GetModuleHandleW.restype = wintypes.HMODULE
kernel32.GetModuleHandleW.argtypes = [wintypes.LPCWSTR]


def _in_letter_l(x, y, size=32):
    """判断图标像素 (x, y) 是否落在字母 L 的笔画上（竖笔 + 底横）。"""
    left = int(size * 0.30)     # 字母左边界
    right = int(size * 0.74)    # 字母右边界
    top = int(size * 0.18)      # 字母上边界
    bottom = int(size * 0.82)   # 字母下边界
    stroke = max(2, size // 14)  # 笔画宽度

    if not (left <= x < right and top <= y < bottom):
        return False
    # 左侧竖笔（通到底）
    if x < left + stroke:
        return True
    # 底部横笔（从左到右）
    if y >= bottom - stroke:
        return True
    return False


def _l_font(size):
    """加载系统粗体字体，用于渲染真正的字母 L。"""
    from PIL import ImageFont
    win = os.environ.get("WINDIR", r"C:\Windows")
    for name in ("arialbd.ttf", "segoeuib.ttf", "msyhbd.ttc"):
        p = os.path.join(win, "Fonts", name)
        if os.path.isfile(p):
            try:
                return ImageFont.truetype(p, size)
            except Exception:
                continue
    return ImageFont.load_default()


def make_ico_bytes(rgb, size=32):
    """生成托盘图标：状态色圆底 + 真实字体的白色字母 L，返回 ICO 字节。"""
    r, g, b = rgb
    try:
        import io
        from PIL import Image, ImageDraw
        scale = 4  # 超采样，缩小后边缘更平滑
        big = size * scale
        img = Image.new("RGBA", (big, big), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        pad = 2
        draw.ellipse([pad, pad, big - pad - 1, big - pad - 1],
                     fill=(r, g, b, 255))
        font = _l_font(int(size * 0.78 * scale))
        draw.text((big // 2, big // 2), "L", font=font,
                  fill=(255, 255, 255, 255), anchor="mm")
        img = img.resize((size, size), Image.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format="ICO", sizes=[(size, size)])
        return buf.getvalue()
    except Exception as exc:
        log("字体渲染图标失败，回退几何绘制：%r" % exc)

    # 回退：无 Pillow 时用几何方式拼出 L（纯标准库）
    xor = bytearray()
    cx = cy = (size - 1) / 2.0
    radius = size / 2.0 - 0.5
    for y in range(size - 1, -1, -1):
        for x in range(size):
            dx, dy = x - cx, y - cy
            inside = (dx * dx + dy * dy) <= radius * radius
            if not inside:
                xor += bytes((0, 0, 0, 0))
            elif _in_letter_l(x, y, size):
                xor += bytes((255, 255, 255, 255))  # 白色 L（BGRA）
            else:
                xor += bytes((b, g, r, 255))        # 状态色圆底（BGRA）
    row_bytes = ((size + 31) // 32) * 4
    and_mask = bytes(row_bytes * size)
    bih = struct.pack("<IiiHHIIiiII", 40, size, size * 2, 1, 32, 0,
                      len(xor) + len(and_mask), 0, 0, 0, 0)
    image = bih + bytes(xor) + and_mask
    header = struct.pack("<HHH", 0, 1, 1)
    entry = struct.pack("<BBBBHHII", size, size, 0, 0, 1, 32, len(image), 22)
    return header + entry + image


def load_icon(rgb, cache={}):
    if rgb in cache:
        return cache[rgb]
    h = None
    try:
        path = os.path.join(tempfile.gettempdir(), "llm_pool_%d_%d_%d.ico" % rgb)
        with open(path, "wb") as f:
            f.write(make_ico_bytes(rgb))
        h = user32.LoadImageW(None, path, IMAGE_ICON, 16, 16, LR_LOADFROMFILE)
        if not h:
            h = user32.LoadImageW(None, path, IMAGE_ICON, 0, 0, LR_LOADFROMFILE)
    except Exception as exc:
        log("load_icon 失败：%r" % exc)
    if not h:
        h = user32.LoadIconW(None, ctypes.c_wchar_p(IDI_APPLICATION))
    cache[rgb] = h
    return h


ICON_GREEN = (46, 160, 67)
ICON_RED = (200, 60, 60)
ICON_AMBER = (210, 150, 40)


def load_dot_bitmap(rgb, cache={}):
    """生成 16x16 彩色圆点位图，用于右键菜单「状态」项着色。"""
    if rgb in cache:
        return cache[rgb]
    h = None
    try:
        import io
        from PIL import Image, ImageDraw
        size = 16
        img = Image.new("RGBA", (size, size), (0, 0, 0, 0))
        d = ImageDraw.Draw(img)
        d.ellipse([1, 1, size - 2, size - 2], fill=(rgb[0], rgb[1], rgb[2], 255))
        buf = io.BytesIO()
        # BMP 不支持 alpha，白色背景在浅色菜单上等同透明
        flat = Image.new("RGB", (size, size), (255, 255, 255))
        flat.paste(img, mask=img.getchannel("A"))
        flat.save(buf, format="BMP")
        path = os.path.join(tempfile.gettempdir(),
                            "llm_pool_dot_%d_%d_%d.bmp" % rgb)
        with open(path, "wb") as f:
            f.write(buf.getvalue())
        h = user32.LoadImageW(None, path, IMAGE_BITMAP, 16, 16, LR_LOADFROMFILE)
    except Exception as exc:
        log("load_dot_bitmap 失败：%r" % exc)
    cache[rgb] = h
    return h


_STATUS_DOT = {"运行中": ICON_GREEN, "运行中（异常）": ICON_AMBER, "已停止": ICON_RED}


class TrayApp:
    CLASS_NAME = "LLMApiPoolTray"

    def __init__(self):
        self.service = BridgeService()
        self.hwnd = None
        self.hicon = None
        self._wndproc = None
        self._icon_id = 1
        self._stop_flag = threading.Event()
        self._explorer_mark = None   # 上一次记录的 explorer PID
        self._last_explorer_pid = None
        self._healing = False        # 自愈/手动重启进行中，避免并发重复拉起
        self._taskbar_msg = None     # explorer 重建任务栏时广播的 TaskbarCreated
        self._last_tip = ""          # 最近一次写入通知区的提示文字（重注册复用）

    def _nid(self):
        nid = NOTIFYICONDATA()
        nid.cbSize = ctypes.sizeof(NOTIFYICONDATA)
        nid.hWnd = self.hwnd
        nid.uID = self._icon_id
        return nid

    def _add_icon(self, hicon, tip):
        """注册托盘图标；已有同名记录时 NIM_ADD 会失败，先删再加一次。"""
        nid = self._nid()
        nid.uFlags = NIF_MESSAGE | NIF_ICON | NIF_TIP
        nid.uCallbackMessage = WM_TRAYICON
        nid.hIcon = hicon
        nid.szTip = tip[:127]
        ok = shell32.Shell_NotifyIconW(NIM_ADD, ctypes.byref(nid))
        if not ok:
            shell32.Shell_NotifyIconW(NIM_DELETE, ctypes.byref(nid))
            ok = shell32.Shell_NotifyIconW(NIM_ADD, ctypes.byref(nid))
        return bool(ok)

    def _icon_present(self):
        """图标此刻是否还在通知区（Shell_NotifyIconGetRect 成功即还在）。

        只看 explorer PID 不可靠：explorer 重建时 NIM_ADD 可能落在任务栏
        尚未就绪的窗口期，返回值又被忽略，就再也没人补注册（2026-12-22）。
        """
        try:
            nii = NOTIFYICONIDENTIFIER()
            nii.cbSize = ctypes.sizeof(NOTIFYICONIDENTIFIER)
            nii.hWnd = self.hwnd
            nii.uID = self._icon_id
            rc = wintypes.RECT()
            hr = shell32.Shell_NotifyIconGetRect(ctypes.byref(nii), ctypes.byref(rc))
            return hr == 0
        except Exception:
            return True   # 探测不了就当正常，避免无谓重注册

    def _current_tip(self):
        """重注册时用最近一次刷新记下的提示文字，不在窗口线程里做网络探测。"""
        return getattr(self, "_last_tip", None) or ("LLM API Pool\n%s" % ADMIN_URL)

    def _readd_icon(self):
        if not self.hwnd or not self.hicon:
            return False
        return self._add_icon(self.hicon, self._current_tip())

    def _update_icon(self, hicon, tip):
        nid = self._nid()
        nid.uFlags = NIF_ICON | NIF_TIP
        nid.hIcon = hicon
        nid.szTip = tip[:127]
        shell32.Shell_NotifyIconW(NIM_MODIFY, ctypes.byref(nid))

    def _remove_icon(self):
        shell32.Shell_NotifyIconW(NIM_DELETE, ctypes.byref(self._nid()))

    def _balloon(self, title, text):
        nid = self._nid()
        nid.uFlags = NIF_INFO
        nid.szInfoTitle = title[:63]
        nid.szInfo = text[:255]
        shell32.Shell_NotifyIconW(NIM_MODIFY, ctypes.byref(nid))

    def _heal_service(self):
        """服务意外退出后自动拉起；仅在托盘存活期间生效。"""
        try:
            ok, msg = self.service.restart()
            log("自愈重启：%s (%s)" % (ok, msg))
            if ok:
                self._balloon("LLM API Pool", "服务意外退出，已自动恢复")
        except Exception as exc:
            log("自愈重启异常：%r" % exc)
        finally:
            self._healing = False

    def _refresh_loop(self):
        last = None
        down_streak = 0
        icon_miss = 0
        while not self._stop_flag.is_set():
            try:
                # explorer 重启自愈：托盘图标是发给旧 explorer 进程的，explorer 一旦
                # 重启（崩溃/手动重启/装驱动），通知区图标会消失但本进程还活着。
                # 检测到 explorer PID 变化就重新注册一次图标。
                exp_pid = self._explorer_pid()
                if exp_pid and exp_pid != self._explorer_mark:
                    first = self._explorer_mark is None
                    self._explorer_mark = exp_pid
                    if not first:
                        log("explorer 重启(pid %s->%s)，重新注册托盘图标"
                            % (self._last_explorer_pid, exp_pid))
                    self._last_explorer_pid = exp_pid
                    self._readd_icon()
                    last = None  # 强制下一轮刷新状态与图标
                    continue
                # 图标自愈：explorer 重建时 NIM_ADD 可能失败/被丢弃，与 PID 变化无关，
                # 每轮直接问通知区「我的图标还在不在」，连续两轮不在才补注册
                # （刚注册完通知区可能有短暂延迟，单次探测失败不算丢）。
                if self.hwnd and not self._icon_present():
                    icon_miss += 1
                    if icon_miss >= 2:
                        if self._readd_icon():
                            log("托盘图标不在通知区，已重新注册")
                            icon_miss = 0
                            last = None
                else:
                    icon_miss = 0
                # 判活以 healthz 为准，端口探测只作辅助：
                # port_listening 是「连上就断」的 TCP 短连接，事件循环繁忙或
                # accept 重挂退避窗口里可能 1.5s 内不完成，属于假阴性；
                # 原先把端口探测当第一判据，导致图标频繁抖成「已停止」。
                health_ok, _ = self.service.health()
                port_ok = self.service.port_listening(timeout=PROBE_TIMEOUT)
                if health_ok:
                    down_streak = 0
                    state, text = "ok", "运行中"
                elif port_ok:
                    down_streak = 0
                    state, text = "warn", "运行中（异常）"
                else:
                    state, text = "down", "已停止"
                    # 服务意外退出自愈：连续端口不通才动作，避免刚启动尚未监听时误判。
                    # 重启前双确认：healthz 仍正常 = 探测假阴性；进程还活着则多观察几轮。
                    # 手动重启期间 _healing 为真，跳过。
                    down_streak += 1
                    if down_streak >= 2 and not self._healing and not self._stop_flag.is_set():
                        proc = self.service.proc
                        proc_alive = bool(proc is not None and proc.poll() is None)
                        health_ok, _ = self.service.health()
                        if should_heal(down_streak, proc_alive, health_ok):
                            self._healing = True
                            threading.Thread(target=self._heal_service, daemon=True).start()
                        elif health_ok:
                            log("自愈跳过：healthz 正常，端口探测误判")
                            down_streak = 0
                if state != last:
                    icon = {"ok": ICON_GREEN, "warn": ICON_AMBER, "down": ICON_RED}[state]
                    h = load_icon(icon)
                    self._last_tip = "LLM API Pool - %s\n%s" % (text, ADMIN_URL)
                    self._update_icon(h, self._last_tip)
                    self.hicon = h
                    last = state
                    log("状态变更：%s" % text)
            except Exception as exc:
                log("刷新状态异常：%r" % exc)
            self._stop_flag.wait(3.0)

    # --- explorer 进程检测 ---
    def _explorer_pid(self):
        """真正持有任务栏（Shell_TrayWnd）的 explorer 进程 PID。

        以前取的是进程快照里第一个 explorer.exe——系统可能同时存在多个
        explorer（12-22 19:50 后就有 15108 与真正的 shell 444340 并存），
        快照顺序不保证第一个是 shell：拿错之后真实 shell 再重启也检测不到，
        图标丢了永远不补（19:51 日志只报了一次「16012->15108」就再没动过）。
        """
        try:
            hwnd = user32.FindWindowW("Shell_TrayWnd", None)
            if hwnd:
                pid = wintypes.DWORD(0)
                user32.GetWindowThreadProcessId(hwnd, ctypes.byref(pid))
                if pid.value:
                    return pid.value
        except Exception:
            pass
        return self._first_explorer_pid()

    # --- explorer 进程检测兜底（Toolhelp32 遍历，纯 ctypes，不额外起进程）---
    def _first_explorer_pid(self):
        TH32CS_SNAPPROCESS = 0x2
        INVALID_HANDLE_VALUE = -1

        class PROCESSENTRY32W(ctypes.Structure):
            _fields_ = [
                ("dwSize", wintypes.DWORD),
                ("cntUsage", wintypes.DWORD),
                ("th32ProcessID", wintypes.DWORD),
                ("th32DefaultHeapID", ctypes.POINTER(ctypes.c_ulong)),
                ("th32ModuleID", wintypes.DWORD),
                ("cntThreads", wintypes.DWORD),
                ("th32ParentProcessID", wintypes.DWORD),
                ("pcPriClassBase", ctypes.c_long),
                ("dwFlags", wintypes.DWORD),
                ("szExeFile", wintypes.WCHAR * 260),
            ]

        kernel32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
        kernel32.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
        kernel32.Process32FirstW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
        kernel32.Process32FirstW.restype = wintypes.BOOL
        kernel32.Process32NextW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
        kernel32.Process32NextW.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        h = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
        if h == INVALID_HANDLE_VALUE:
            return None
        try:
            pe = PROCESSENTRY32W()
            pe.dwSize = ctypes.sizeof(PROCESSENTRY32W)
            if not kernel32.Process32FirstW(h, ctypes.byref(pe)):
                return None
            while True:
                if pe.szExeFile.lower() == "explorer.exe":
                    return pe.th32ProcessID
                if not kernel32.Process32NextW(h, ctypes.byref(pe)):
                    return None
        finally:
            kernel32.CloseHandle(h)

    def _draw_status_item(self, lparam):
        """自绘「状态」菜单项，强制用状态色（绿/黄/红）而非系统灰色。"""
        dis = ctypes.cast(lparam, ctypes.POINTER(DRAWITEMSTRUCT)).contents
        if dis.itemID != CMD_STATUS:
            return
        status = self.service.status_text()
        rgb = _STATUS_DOT.get(status, ICON_RED)
        # COLORREF 是 0x00BBGGRR
        color = (rgb[2] << 16) | (rgb[1] << 8) | rgb[0]
        hdc, rc = dis.hDC, dis.rcItem
        selected = bool(dis.itemState & ODS_SELECTED)
        bg = user32.GetSysColor(COLOR_HIGHLIGHT if selected else COLOR_MENU)
        brush = gdi32.CreateSolidBrush(bg)
        user32.FillRect(hdc, ctypes.byref(rc), brush)
        gdi32.DeleteObject(brush)
        # 圆点：垂直居中，8x8
        cy = (rc.top + rc.bottom) // 2
        cx = rc.left + 11
        dot_brush = gdi32.CreateSolidBrush(color)
        old = gdi32.SelectObject(hdc, dot_brush)
        gdi32.Ellipse(hdc, cx - 4, cy - 4, cx + 4, cy + 4)
        gdi32.SelectObject(hdc, old)
        gdi32.DeleteObject(dot_brush)
        # 文字：状态色；选中时保持状态色，确保绿色可见
        gdi32.SetTextColor(hdc, color)
        gdi32.SetBkMode(hdc, TRANSPARENT)
        text_rc = wintypes.RECT(rc.left + 24, rc.top, rc.right, rc.bottom)
        user32.DrawTextW(hdc, "状态：%s" % status, -1,
                         ctypes.byref(text_rc), DT_LEFT | DT_VCENTER | DT_SINGLELINE)

    def _show_menu(self):
        menu = user32.CreatePopupMenu()
        if not menu:
            return
        cmd = None
        try:
            status = self.service.status_text()
            # 自绘状态项：Windows 会把禁用菜单项的位图/文字一起灰度化，
            # 只有 owner-draw 才能强制显示绿色/黄色/红色。
            user32.AppendMenuW(menu, MF_OWNERDRAW, CMD_STATUS, None)
            user32.AppendMenuW(menu, MF_SEPARATOR, 0, None)
            user32.AppendMenuW(menu, MF_STRING, CMD_ADMIN, "打开管理面板")
            user32.AppendMenuW(menu, MF_STRING, CMD_LOG, "打开日志目录")
            user32.AppendMenuW(menu, MF_SEPARATOR, 0, None)
            auto_flag = MF_CHECKED if autostart_enabled() else 0
            user32.AppendMenuW(menu, MF_STRING | auto_flag, CMD_AUTOSTART, "开机自启动")
            user32.AppendMenuW(menu, MF_STRING, CMD_RESTART, "重启服务")
            user32.AppendMenuW(menu, MF_SEPARATOR, 0, None)
            user32.AppendMenuW(menu, MF_STRING, CMD_EXIT, "退出")

            pt = POINT()
            user32.GetCursorPos(ctypes.byref(pt))
            user32.SetForegroundWindow(self.hwnd)
            cmd = user32.TrackPopupMenu(
                menu, TPM_RIGHTBUTTON | TPM_RETURNCMD | TPM_NONOTIFY,
                pt.x, pt.y, 0, self.hwnd, None)
        finally:
            user32.DestroyMenu(menu)

        if cmd == CMD_ADMIN:
            self._open_admin()
        elif cmd == CMD_LOG:
            self._open_log_dir()
        elif cmd == CMD_AUTOSTART:
            self._toggle_autostart()
        elif cmd == CMD_RESTART:
            self._do_restart()
        elif cmd == CMD_EXIT:
            self._do_exit()

    def _open_admin(self):
        try:
            webbrowser.open(ADMIN_URL)
        except Exception as exc:
            log("打开管理面板失败：%r" % exc)

    def _open_log_dir(self):
        try:
            os.startfile(LOG_DIR)
        except Exception as exc:
            log("打开目录失败：%r" % exc)

    def _toggle_autostart(self):
        target = not autostart_enabled()
        try:
            ok, msg = set_autostart(target)
            self._balloon("LLM API Pool", msg)
            log("开机自启：%s" % msg)
        except Exception as exc:
            log("切换自启失败：%r" % exc)

    def _do_restart(self):
        def work():
            self._healing = True   # 手动重启期间抑制自愈，避免并发拉起
            try:
                ok, msg = self.service.restart()
                self._balloon("LLM API Pool", "重启%s：%s" % ("成功" if ok else "失败", msg))
            finally:
                self._healing = False
        threading.Thread(target=work, daemon=True).start()

    def _do_exit(self):
        self._stop_flag.set()
        threading.Thread(target=self.service.stop, daemon=True).start()
        threading.Thread(target=self._delayed_quit, daemon=True).start()

    def _delayed_quit(self):
        time.sleep(1.5)
        user32.PostMessageW(self.hwnd, WM_DESTROY, 0, 0)

    def _wnd_proc(self, hwnd, msg, wparam, lparam):
        if self._taskbar_msg and msg == self._taskbar_msg:
            # explorer 重建任务栏时广播；这是重新注册图标最直接的时机。
            self._readd_icon()
            return 0
        if msg == WM_DRAWITEM:
            self._draw_status_item(lparam)
            return 0
        if msg == WM_TRAYICON:
            if lparam == WM_RBUTTONUP:
                self._show_menu()
            elif lparam == WM_LBUTTONDBLCLK:
                self._open_admin()
            return 0
        if msg == WM_DESTROY:
            self._remove_icon()
            user32.PostQuitMessage(0)
            return 0
        return user32.DefWindowProcW(hwnd, msg, wparam, lparam)

    def run(self):
        hinst = kernel32.GetModuleHandleW(None)
        self._wndproc = WNDPROC(self._wnd_proc)
        wc = WNDCLASS()
        wc.lpfnWndProc = self._wndproc
        wc.hInstance = hinst
        wc.lpszClassName = self.CLASS_NAME
        user32.RegisterClassW(ctypes.byref(wc))
        self.hwnd = user32.CreateWindowExW(
            0, self.CLASS_NAME, "LLM API Pool", 0, 0, 0, 0, 0,
            None, None, hinst, None)
        if not self.hwnd:
            raise RuntimeError("创建托盘窗口失败：%s" % ctypes.GetLastError())

        self._taskbar_msg = user32.RegisterWindowMessageW("TaskbarCreated")
        running = self.service.port_listening(timeout=PROBE_TIMEOUT)
        self.hicon = load_icon(ICON_GREEN if running else ICON_RED)
        self._last_tip = "LLM API Pool - %s\n%s" % (
            "运行中" if running else "已停止", ADMIN_URL)
        self._add_icon(self.hicon, self._last_tip)
        threading.Thread(target=self._refresh_loop, daemon=True).start()

        if not running:
            def boot():
                ok, msg = self.service.start()
                log("boot: %s (%s)" % (ok, msg))
                self._balloon("LLM API Pool",
                              "服务已启动" if ok else "服务启动失败：%s" % msg)
            threading.Thread(target=boot, daemon=True).start()

        msg = wintypes.MSG()
        while user32.GetMessageW(ctypes.byref(msg), None, 0, 0) > 0:
            user32.TranslateMessage(ctypes.byref(msg))
            user32.DispatchMessageW(ctypes.byref(msg))
        self._remove_icon()
        return 0


_SINGLE_MUTEX = None  # 进程生命周期内持有，防 GC 释放


def acquire_single_instance():
    """命名互斥：同一会话只允许一个托盘进程。

    HKCU Run、计划任务、手动双击都可能拉起 tray.py；没有这把锁就会双开：
    两个托盘各跑一套 _refresh_loop，抢着自愈服务（一个刚 start 另一个就 terminate），
    还各写同一份 tray.log 互相踩踏（2026-12-14 实机双图标即此因）。
    拿不到句柄时放行，宁可极小概率双开也不能让托盘起不来。
    """
    global _SINGLE_MUTEX
    try:
        k32 = ctypes.windll.kernel32
        k32.CreateMutexW.argtypes = [wintypes.LPCWSTR, wintypes.BOOL, wintypes.LPCWSTR]
        k32.CreateMutexW.restype = wintypes.HANDLE
        h = k32.CreateMutexW(None, True, "Local\\LLMApiPoolTray_Singleton")
        if not h:
            return True
        if k32.GetLastError() == 183:  # ERROR_ALREADY_EXISTS
            k32.CloseHandle(h)
            return False
        _SINGLE_MUTEX = h
        return True
    except Exception:  # noqa: BLE001 锁本身不该挡住托盘
        return True


def main():
    if not acquire_single_instance():
        log("已有托盘实例，本次启动退出")
        return 0
    return TrayApp().run()


if __name__ == "__main__":
    sys.exit(main())
