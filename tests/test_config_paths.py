"""配置路径解析测试（全在临时目录，不碰真实用户配置）。

验证：显式环境变量优先、用户目录优先、旧项目目录一次性迁移且不删原文件、
迁移失败兜底、只读解析不落盘。
运行：C:/Python314/python.exe tests/test_config_paths.py
"""
import json
import os
import shutil
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

APP = os.path.join(os.path.dirname(__file__), "..", "app")
sys.path.insert(0, APP)

from config_paths import resolve_config_path, resolve_logs_dir  # noqa: E402

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS ", name)
    else:
        FAIL += 1
        print("  FAIL ", name, extra)


@contextmanager
def env(**kw):
    old = {}
    for k, v in kw.items():
        old[k] = os.environ.get(k)
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = str(v)
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def write_cfg(path, tag):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"tag": tag}), encoding="utf-8")


def main():
    with tempfile.TemporaryDirectory(prefix="llm_pool_paths_") as td:
        root = Path(td)
        project = root / "project"
        home = root / "home"
        project.mkdir()

        print("== P1 显式路径最高优先级 ==")
        explicit = root / "custom.json"
        write_cfg(explicit, "explicit")
        write_cfg(project / "config.json", "legacy")
        write_cfg(home / "config.json", "home")
        with env(LLM_POOL_CONFIG=explicit, LLM_POOL_CONFIG_HOME=home):
            p, note = resolve_config_path(project, migrate=False)
            check("LLM_POOL_CONFIG 覆盖用户目录", p == explicit, p)
            check("显式路径无迁移提示", note == "", note)

        print("== P2 用户目录优先，不覆盖 ==")
        with env(LLM_POOL_CONFIG=None, LLM_POOL_CONFIG_HOME=home):
            p, note = resolve_config_path(project, migrate=True)
            check("用户目录配置胜出", p == home / "config.json", p)
            check("不提示迁移", note == "", note)
            check("用户配置未被覆盖",
                  json.loads(p.read_text(encoding="utf-8"))["tag"] == "home")

        print("== P3 旧项目配置一次性迁移 ==")
        fresh_home = root / "home2"
        with env(LLM_POOL_CONFIG=None, LLM_POOL_CONFIG_HOME=fresh_home):
            p, note = resolve_config_path(project, migrate=True)
            check("迁移到用户目录", p == fresh_home / "config.json", p)
            check("有迁移提示", "复制" in note, note)
            check("迁移内容一致",
                  json.loads(p.read_text(encoding="utf-8"))["tag"] == "legacy")
            check("原项目文件仍在", (project / "config.json").is_file())
            p2, note2 = resolve_config_path(project, migrate=True)
            check("第二次不再迁移", note2 == "" and p2 == p, (p2, note2))

        print("== P4 只读解析不落盘 ==")
        ro_home = root / "home_ro"
        with env(LLM_POOL_CONFIG=None, LLM_POOL_CONFIG_HOME=ro_home):
            p, note = resolve_config_path(project, migrate=False)
            check("只读时返回旧路径", p == project / "config.json", p)
            check("只读时不建用户目录", not ro_home.exists())

        print("== P5 迁移失败兜底旧路径 ==")
        blocked = root / "blocked_home"
        blocked.write_text("not a dir", encoding="utf-8")
        with env(LLM_POOL_CONFIG=None, LLM_POOL_CONFIG_HOME=blocked):
            p, note = resolve_config_path(project, migrate=True)
            check("迁移失败退回项目目录", p == project / "config.json", p)
            check("失败原因可见", "迁移失败" in note, note)

        print("== P6 全新部署无配置 ==")
        empty_project = root / "empty_project"
        empty_project.mkdir()
        empty_home = root / "empty_home"
        with env(LLM_POOL_CONFIG=None, LLM_POOL_CONFIG_HOME=empty_home):
            p, note = resolve_config_path(empty_project, migrate=True)
            check("指向用户目录待创建位置", p == empty_home / "config.json", p)
            check("不误建空配置", not p.exists())
            check("无迁移提示", note == "", note)

        print("== P7 日志目录迁移与续接 ==")
        legacy_logs = project / "logs"
        legacy_logs.mkdir(exist_ok=True)
        (legacy_logs / "token_ledger.json").write_text("{\"v\":1}", encoding="utf-8")
        (legacy_logs / "recent_requests.json").write_text("[1]", encoding="utf-8")
        (legacy_logs / "pool.log").write_text("noise", encoding="utf-8")
        log_home = root / "log_home"
        with env(LLM_POOL_CONFIG_HOME=log_home, LLM_POOL_LOGS_DIR=None):
            p, note = resolve_logs_dir(project, sync=True)
            user_logs = log_home / "logs"
            check("日志迁到用户目录", p == user_logs, p)
            check("有迁移提示", "logs" in note, note)
            check("账本已复制",
                  (user_logs / "token_ledger.json").read_text(encoding="utf-8") == '{"v":1}')
            check("历史已复制", (user_logs / "recent_requests.json").is_file())
            check("旧目录仍在", legacy_logs.is_dir())
            check("pool.log 不搬过去", not (user_logs / "pool.log").exists())

            # 重启间隙里老进程继续写旧文件：较新的那份要被补过去。
            future = time.time() + 30
            old_ledger = legacy_logs / "token_ledger.json"
            old_ledger.write_text("{\"v\":2}", encoding="utf-8")
            os.utime(str(old_ledger), (future, future))
            old_recent = legacy_logs / "recent_requests.json"
            os.utime(str(old_recent), (future - 20, future - 20))
            user_recent = user_logs / "recent_requests.json"
            user_recent.write_text("[1,2]", encoding="utf-8")
            os.utime(str(user_recent), (future + 10, future + 10))
            p2, note2 = resolve_logs_dir(project, sync=True)
            check("较新的旧账本被补齐",
                  (user_logs / "token_ledger.json").read_text(encoding="utf-8") == '{"v":2}')
            check("较新的用户历史不被覆盖",
                  user_recent.read_text(encoding="utf-8") == "[1,2]", note2)

        print("== P8 日志目录显式覆盖 ==")
        custom_logs = root / "custom_logs"
        with env(LLM_POOL_LOGS_DIR=custom_logs, LLM_POOL_CONFIG_HOME=log_home):
            p, note = resolve_logs_dir(project, sync=False)
            check("LLM_POOL_LOGS_DIR 最高优先级", p == custom_logs, p)
            check("显式路径无提示", note == "")

    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
