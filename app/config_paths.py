"""
配置路径解析：用户目录优先，兼容项目目录旧布局
==============================================

重新部署（删掉项目目录后重新 clone）时，放在项目里的 config.json 会被一起
清掉。这里把配置放到用户目录，项目目录只作为旧安装的兼容来源：

优先级（高到低）：
  1. 环境变量 LLM_POOL_CONFIG       —— 显式指定配置文件，便携部署 / 测试用
  2. 用户配置目录/config.json       —— 默认位置，管理页保存也写这里
  3. 项目目录/config.json           —— 老布局兼容；首次运行时复制一份到用户目录

用户配置目录：
  Windows: %APPDATA%/llm-api-pool
  Linux/Mac: $XDG_CONFIG_HOME/llm-api-pool 或 ~/.config/llm-api-pool
  LLM_POOL_CONFIG_HOME 可整体覆盖这个目录（便携部署）

老文件只复制、不删除、不改名；用户目录已有配置时绝不覆盖。

同一套规则也管运行时日志目录：默认 `%APPDATA%/llm-api-pool/logs`（或 XDG 对应位置），
`LLM_POOL_LOGS_DIR` 可单独覆盖。首次运行把项目目录 `logs/` 复制过去，之后每次启动
把比用户副本更新的旧文件补齐——这样"先改代码、后重启"的间隙也不会丢统计。
旧目录保留不删，等确认用户副本无误后由人手动清理。
"""
import hashlib
import json
import os
import shutil
import stat
import tempfile
from pathlib import Path

APP_DIRNAME = "llm-api-pool"
CONFIG_FILENAME = "config.json"
# 访问日志已默认关闭，旧的 pool.log 是历史噪音，不往用户目录搬。
SKIP_LOG_FILES = {"pool.log"}
# 复制时记下源文件指纹：重启时只要旧文件变了就补过去，不受测试进程
# 或墙钟时间影响（"改完代码还没重启"那段时间老进程仍在写旧目录）。
LOG_MARKER = ".migration_hashes.json"


def config_home():
    """返回用户级配置目录（不创建）。"""
    override = os.environ.get("LLM_POOL_CONFIG_HOME")
    if override:
        return Path(override).expanduser()
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            return Path(appdata) / APP_DIRNAME
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg) / APP_DIRNAME
    return Path.home() / ".config" / APP_DIRNAME


def _copy_into(src: Path, dst: Path):
    """同目录临时文件 + os.replace，避免复制到一半被读到。"""
    dst.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(dst.parent),
                               prefix=".migrate-", suffix=".tmp")
    os.close(fd)
    try:
        shutil.copy2(str(src), tmp)
        os.replace(tmp, str(dst))
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass
    try:
        os.chmod(str(dst), stat.S_IRUSR | stat.S_IWUSR)  # POSIX 下 600
    except OSError:
        pass


def resolve_config_path(project_dir, migrate=True):
    """解析配置文件路径，返回 (Path, 说明文字)。

    migrate=False 只解析不落盘，供测试 / 只读工具使用。
    """
    explicit = os.environ.get("LLM_POOL_CONFIG")
    if explicit:
        return Path(explicit).expanduser(), ""

    user_cfg = config_home() / CONFIG_FILENAME
    legacy = Path(project_dir) / CONFIG_FILENAME

    if user_cfg.is_file():
        return user_cfg, ""

    if not legacy.is_file():
        return user_cfg, ""

    if not migrate:
        return legacy, ""

    try:
        _copy_into(legacy, user_cfg)
        return user_cfg, "已将项目目录的 config.json 复制到用户配置目录（原文件保留）"
    except Exception as e:  # 用户目录不可写时退回旧布局，不能让服务起不来
        return legacy, "配置迁移失败，暂用项目目录 config.json：%s" % e


_CACHED_LOGS_DIR = None


def logs_dir():
    """返回已解析的日志目录（进程内缓存，避免每个模块各同步一次）。"""
    global _CACHED_LOGS_DIR
    if _CACHED_LOGS_DIR is None:
        _CACHED_LOGS_DIR, _ = resolve_logs_dir()
    return _CACHED_LOGS_DIR


def _hash_file(path: Path):
    h = hashlib.sha256()
    with open(str(path), "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_marker(user_logs: Path):
    try:
        return json.loads((user_logs / LOG_MARKER).read_text(encoding="utf-8"))
    except Exception:
        return {}


def _save_marker(user_logs: Path, marker):
    try:
        (user_logs / LOG_MARKER).write_text(
            json.dumps(marker, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def _legacy_log_files(legacy: Path):
    try:
        for src in sorted(legacy.iterdir()):
            if (src.is_file() and not src.name.startswith(".")
                    and src.name not in SKIP_LOG_FILES):
                yield src
    except Exception:
        return


def _sync_legacy_logs(user_logs: Path, legacy: Path):
    """把旧目录相对复制时发生变化的文件补过去，返回说明文字。"""
    marker = _load_marker(user_logs)
    copied = []
    try:
        for src in _legacy_log_files(legacy):
            current = _hash_file(src)
            dst = user_logs / src.name
            old = marker.get(src.name)
            if old is not None:
                need = current != old
            else:  # 老安装没有指纹文件，退回时间戳判断
                need = (not dst.is_file()
                        or src.stat().st_mtime > dst.stat().st_mtime + 1)
            if not need:
                continue
            _copy_into(src, dst)
            marker[src.name] = current
            copied.append(src.name)
    except Exception:
        return ""
    if copied:
        _save_marker(user_logs, marker)
    return "已从项目目录补齐日志：%s" % ", ".join(copied) if copied else ""


def resolve_logs_dir(project_dir=None, sync=True):
    """解析日志目录，返回 (Path, 说明文字)。

    sync=False 只解析不落盘，供测试 / 只读工具使用。
    """
    explicit = os.environ.get("LLM_POOL_LOGS_DIR")
    if explicit:
        return Path(explicit).expanduser(), ""

    user_logs = config_home() / "logs"
    root = (Path(project_dir) if project_dir
            else Path(__file__).resolve().parent.parent)
    legacy = root / "logs"

    if user_logs.is_dir():
        return user_logs, (_sync_legacy_logs(user_logs, legacy)
                           if sync and legacy.is_dir() else "")

    if not legacy.is_dir():
        return user_logs, ""

    if not sync:
        return legacy, ""

    try:
        shutil.copytree(str(legacy), str(user_logs), dirs_exist_ok=True,
                        ignore=lambda _dir, names: [n for n in names
                                                    if n in SKIP_LOG_FILES])
        marker = {}
        for src in _legacy_log_files(legacy):
            try:
                marker[src.name] = _hash_file(src)
            except OSError:
                pass
        _save_marker(user_logs, marker)
        return user_logs, "已将项目目录 logs 复制到用户目录（原文件保留）"
    except Exception as e:  # 用户目录不可写时退回旧布局，不能让服务起不来
        return legacy, "日志目录迁移失败，暂用项目目录 logs：%s" % e
