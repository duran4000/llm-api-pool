# -*- coding: utf-8 -*-
"""
回归：zhanlu build 模式下 write/edit 工具必须能被批准。

背景（2026-12-14 实测，推翻早期结论）：
- 早期适配器用 `zl serve --settings '{"permission":{"*":"allow"}}'`，
  结果 44 次 write + 1 次 edit 全部卡在 running，文件从未落盘，客户端 90s 超时。
- bash/read 工具正常，因为用户 ~/.zhanlu/zhanlu.json 里有 bash 的 allow 规则。
- 从 zl.exe 打包代码提取到：write/edit/patch 统一映射到 `permission.edit`，
  且 `ZL_PERMISSION` 环境变量是合并优先级最高的 permission 覆盖层。
- 对照实验：同样的 write 请求，`zl run --auto` 7.7s 成功落盘；
  serve + ZL_PERMISSION='{"edit":"allow"}' 3.6~7s 成功落盘。
本测试固化这些结论，防止回退到 --settings 方案。
"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

passed = 0
failed = 0


def check(name, cond):
    global passed, failed
    if cond:
        passed += 1
        print("OK  ", name)
    else:
        failed += 1
        print("FAIL", name)


def test_source():
    zl = (ROOT / "app" / "adapters" / "zhanlu_kilo.py").read_text(encoding="utf-8")
    # 必须用 ZL_PERMISSION 覆盖层，且包含 edit（放行 write/edit/patch）
    check("定义 AUTO_APPROVE_PERMISSION", "AUTO_APPROVE_PERMISSION" in zl)
    check("权限值放行 edit", '"edit":"allow"' in zl)
    check("权限值放行 bash", '"bash":"allow"' in zl)
    check("注入 ZL_PERMISSION 环境变量", 'env["ZL_PERMISSION"] = AUTO_APPROVE_PERMISSION' in zl)
    check("Popen 命令行移除无效的 --settings", '"--settings"' not in zl)
    check("serve 命令只带 --port 0", '[zl, "serve", "--port", "0"]' in zl)
    # 头部注释记录真实根因
    check("注释记录 write/edit/patch→edit 映射", "write/edit/patch" in zl and "permission.edit" in zl)


def test_docs():
    doc = (ROOT / "docs" / "DEVNOTES.md").read_text(encoding="utf-8")
    check("DEVNOTES 记录 ZL_PERMISSION", "ZL_PERMISSION" in doc)
    check("DEVNOTES 记录 edit 映射", "permission.edit" in doc or "write/edit/patch" in doc)


def test_config_example():
    cfg = (ROOT / "config.example.json").read_text(encoding="utf-8")
    # config.example 不该残留旧的 --settings 说法；agent 应为 build
    check("示例配置无旧 --settings 授权说明", "permission.*allow" not in cfg)
    check("示例配置 agent=build", '"agent": "build"' in cfg)


if __name__ == "__main__":
    test_source()
    test_docs()
    test_config_example()
    print("\n通过 %d / 失败 %d" % (passed, failed))
    sys.exit(1 if failed else 0)
