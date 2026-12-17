"""
config_editor 单元测试：校验 / 密钥合并 / 原子写回 / 脱敏。
运行：C:/Python314/python.exe tests/test_config_editor.py
"""
import copy
import json
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))

from config_editor import (  # noqa: E402
    validate_config, merge_secrets, save_config, mask_config,
)

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS %s" % name)
    else:
        FAIL += 1
        print("  FAIL %s  %s" % (name, detail))


BASE = {
    "host": "127.0.0.1", "port": 8090,
    "keys": ["sk-local-pool"], "require_key": True,
    "public_prefixes": ["/v1/", "/healthz"],
    "pool": {"fail_threshold": 3, "cooldown": 300,
             "half_open_probes": 1, "affinity_window": 15,
             "prefer_official": False},
    "channels": [
        {"id": "web", "kind": "web", "name": "网页", "priority": 1,
         "account": {"mobile": "139", "password": "pw1"}},
        {"id": "official", "kind": "official", "name": "官方", "priority": 2,
         "api_key": "sk-abc", "base_url": "https://api.deepseek.com/v1"},
        {"id": "mw", "kind": "mobilework", "name": "本地", "priority": 3,
         "port_file": "~/.mobilework/model-proxy-port"},
    ],
}


def test_validate():
    print("[validate_config]")
    cfg, errs, warns = validate_config(copy.deepcopy(BASE))
    check("合法配置无错误", not errs, str(errs))
    check("channels 按优先级排序", [c["id"] for c in cfg["channels"]] == ["web", "official", "mw"])
    check("数字 coercion", cfg["pool"]["fail_threshold"] == 3)

    bad_id = copy.deepcopy(BASE)
    bad_id["channels"][0]["id"] = "非法 id!"
    _, errs, _ = validate_config(bad_id)
    check("非法 id 报错", any("id 不合法" in e for e in errs), str(errs))

    dup = copy.deepcopy(BASE)
    dup["channels"][1]["id"] = "web"
    _, errs, _ = validate_config(dup)
    check("重复 id 报错", any("重复" in e for e in errs), str(errs))

    badkind = copy.deepcopy(BASE)
    badkind["channels"][0]["kind"] = "openai"
    _, errs, _ = validate_config(badkind)
    check("未知类型报错", any("未知类型" in e for e in errs), str(errs))

    noweb = copy.deepcopy(BASE)
    noweb["channels"][0]["account"] = {}
    _, errs, _ = validate_config(noweb)
    check("web 无账号报错", any("mobile 或 email" in e for e in errs), str(errs))

    string_prio = copy.deepcopy(BASE)
    string_prio["channels"][0]["priority"] = "7"
    cfg, errs, _ = validate_config(string_prio)
    web_ch = [c for c in cfg["channels"] if c["id"] == "web"][0]
    check("字符串优先级被转换", not errs and web_ch["priority"] == 7, str(errs))


def test_merge():
    print("[merge_secrets]")
    new = copy.deepcopy(BASE)
    new["channels"][0]["account"] = {"mobile": "139", "password": "", "token": "…abc…"}
    new["channels"][1]["api_key"] = "…masked…"
    old = copy.deepcopy(BASE)
    old["channels"][0]["account"]["password"] = "real-pw"
    old["channels"][0]["account"]["token"] = "real-token"
    old["channels"][1]["api_key"] = "real-key"
    old["channels"][0]["guard"] = {"muted_until": 999, "muted_reason": "x"}
    merged = merge_secrets(new, old)
    web_m = [c for c in merged["channels"] if c["id"] == "web"][0]
    off_m = [c for c in merged["channels"] if c["id"] == "official"][0]
    check("空密码沿用旧值", web_m["account"]["password"] == "real-pw")
    check("掩码 token 沿用旧值", web_m["account"]["token"] == "real-token")
    check("掩码 api_key 沿用旧值", off_m["api_key"] == "real-key")
    check("guard muted 保留运行值", web_m["guard"]["muted_until"] == 999)

    # 显式填写的新值不被覆盖
    explicit = copy.deepcopy(BASE)
    explicit["channels"][1]["api_key"] = "sk-new-key"
    merged2 = merge_secrets(explicit, old)
    off2 = [c for c in merged2["channels"] if c["id"] == "official"][0]
    check("新填 api_key 不被覆盖", off2["api_key"] == "sk-new-key")

    # 新通道（旧配置无此 id）不合并
    brand = copy.deepcopy(BASE)
    brand["channels"].append({"id": "newbie", "kind": "official",
                              "api_key": "", "name": "新", "priority": 9})
    merged3 = merge_secrets(brand, old)
    nb = [c for c in merged3["channels"] if c["id"] == "newbie"][0]
    check("新通道 api_key 保持空", nb.get("api_key") == "", str(nb))

    # 新配置 web 通道缺 guard 字段时，也要把磁盘封禁现场补回去
    oldg = copy.deepcopy(old)
    oldg["channels"][0]["guard"] = {"muted_until": 12345, "muted_reason": "risk"}
    merged4 = merge_secrets(copy.deepcopy(BASE), oldg)
    w4 = [c for c in merged4["channels"] if c["id"] == "web"][0]
    check("缺 guard 时补回 muted_until", w4["guard"]["muted_until"] == 12345)


def test_save_mask():
    print("[save_config / mask_config]")
    masked = mask_config(BASE)
    check("掩码后不含明文密钥",
          "sk-abc" not in json.dumps(masked) and "pw1" not in json.dumps(masked),
          json.dumps(masked))
    off = [c for c in masked["channels"] if c["id"] == "official"][0]
    check("短密钥全掩", off["api_key"] == "••••••", off["api_key"])
    pw = [c for c in masked["channels"] if c["id"] == "web"][0]["account"]["password"]
    check("短密码全掩", "pw1" not in pw and "•" in pw, pw)
    # 长密钥保留前后缀（16 字符 sk-abcdef0123456789）
    longcfg = copy.deepcopy(BASE)
    longcfg["channels"][1]["api_key"] = "sk-abcdef0123456789"
    lm = mask_config(longcfg)
    lo = [c for c in lm["channels"] if c["id"] == "official"][0]["api_key"]
    check("长密钥保留前后缀", lo.startswith("sk-abc") and lo.endswith("6789"), lo)

    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "config.json"
        hint = save_config(BASE, p)
        check("写回成功", p.exists() and "config.json" in hint)
        data = json.loads(p.read_text(encoding="utf-8"))
        check("读回一致", data["channels"][0]["id"] == "web")
        # 再保存一次，应产生 .bak
        save_config(BASE, p)
        check("备份生成", (Path(td) / "config.json.bak").exists())


def test_protected_and_pool():
    """内置通道保护 + 资源池校验 + 改名保密钥。"""
    old = copy.deepcopy(BASE)
    old["channels"][0]["account"]["password"] = "secret-pw"
    old["channels"][2]["upstream_api_key"] = "mw-key"

    # 内置通道改名：允许，密钥按 kind 保留
    renamed = copy.deepcopy(BASE)
    renamed["channels"][0]["id"] = "web-renamed"
    renamed["channels"][0]["account"] = {"mobile": "139", "password": ""}
    renamed["channels"][2]["id"] = "mw-renamed"
    cfg, errs, _ = validate_config(renamed, old_cfg=old)
    check("内置通道改名允许", not errs, errs)
    merged = merge_secrets(cfg, old)
    pw = merged["channels"][0]["account"].get("password")
    check("web 改名保留密码", pw == "secret-pw", pw)

    # 删除内置通道 / 改类型：拦截
    deleted = copy.deepcopy(BASE)
    deleted["channels"] = [c for c in deleted["channels"] if c["kind"] != "web"]
    _, errs, _ = validate_config(deleted, old_cfg=old)
    check("删除 web 被拦截", any("内置通道" in e for e in errs), errs)
    changed = copy.deepcopy(BASE)
    changed["channels"][0]["kind"] = "official"
    _, errs, _ = validate_config(changed, old_cfg=old)
    check("内置通道改类型被拦截", any("内置通道" in e for e in errs), errs)

    # 2026-12-15：zhanlu 与 mobilework 同属内置通道
    zl_base = copy.deepcopy(BASE)
    zl_base["channels"].append(
        {"id": "zl", "kind": "zhanlu_kilo", "name": "Zhanlu", "priority": 4})
    zl_old = copy.deepcopy(zl_base)
    zl_deleted = copy.deepcopy(zl_base)
    zl_deleted["channels"] = [c for c in zl_deleted["channels"] if c["kind"] != "zhanlu_kilo"]
    _, errs, _ = validate_config(zl_deleted, old_cfg=zl_old)
    check("删除 zhanlu 被拦截", any("内置通道" in e for e in errs), errs)
    zl_changed = copy.deepcopy(zl_base)
    zl_changed["channels"][-1]["kind"] = "official"
    _, errs, _ = validate_config(zl_changed, old_cfg=zl_old)
    check("zhanlu 改类型被拦截", any("内置通道" in e for e in errs), errs)
    zl_renamed = copy.deepcopy(zl_base)
    zl_renamed["channels"][-1]["id"] = "zl-new"
    cfg_z, errs, _ = validate_config(zl_renamed, old_cfg=zl_old)
    check("zhanlu 改名允许", not errs, errs)
    check("废弃 name_prefix 字段被清除",
          "name_prefix" not in cfg_z["channels"][-1], cfg_z["channels"][-1])
    zl_stale = copy.deepcopy(zl_base)
    zl_stale["channels"][-1]["name_prefix"] = "any-old-value"
    cfg_p, errs, _ = validate_config(zl_stale, old_cfg=zl_old)
    check("旧配置残留 name_prefix 保存时清掉", not errs
          and "name_prefix" not in cfg_p["channels"][-1], errs)

    # 普通通道可删
    ordinary = copy.deepcopy(BASE)
    ordinary["channels"] = [c for c in ordinary["channels"] if c["kind"] != "official"]
    _, errs, _ = validate_config(ordinary, old_cfg=old)
    check("普通通道可删", not errs, errs)

    # 资源池校验
    pool_cfg = copy.deepcopy(BASE)
    pool_cfg["model_pool"] = [
        {"id": "deepseek-chat", "providers": ["official", "web"], "enabled": True},
        {"id": "auto", "providers": ["mw"]},
    ]
    cfg, errs, _ = validate_config(pool_cfg)
    check("资源池校验通过", not errs, errs)
    check("资源池顺序保留", [m["id"] for m in cfg["model_pool"]] ==
          ["deepseek-chat", "auto"], cfg["model_pool"])
    check("资源池默认启用", all(m["enabled"] for m in cfg["model_pool"]), cfg["model_pool"])

    bad = copy.deepcopy(pool_cfg)
    bad["model_pool"][0]["providers"] = ["no-such-channel"]
    _, errs, _ = validate_config(bad)
    check("资源池未知提供者被拦截", any("未知通道" in e for e in errs), errs)

    bad2 = copy.deepcopy(pool_cfg)
    bad2["model_pool"] = "not-a-list"
    _, errs, _ = validate_config(bad2)
    check("资源池非数组被拦截", any("model_pool 必须是数组" in e for e in errs), errs)


def test_masked_keys_preserved():
    """管理页保存的掩码 key 不能写回磁盘（短值全掩 • 与长值 … 都要识别）。"""
    old = copy.deepcopy(BASE)
    old["keys"] = ["sk-real-secret"]
    masked = copy.deepcopy(old)
    masked["keys"] = ["•••••••"]
    merged = merge_secrets(masked, old)
    check("短掩码 key 保留真实值", merged["keys"] == ["sk-real-secret"], merged["keys"])
    masked["keys"] = ["sk-re…cret"]
    merged = merge_secrets(masked, old)
    check("长掩码 key 保留真实值", merged["keys"] == ["sk-real-secret"], merged["keys"])


def test_quiet_hours():
    out, errors, _ = validate_config(copy.deepcopy(BASE))
    check("quiet_hours 默认段",
          out.get("quiet_hours") == {"enabled": False, "ranges": ["23:00-07:00"]},
          (out.get("quiet_hours"), errors))
    bad = copy.deepcopy(BASE)
    bad["quiet_hours"] = {"enabled": True, "ranges": ["22:00", "23:00-07:00"]}
    out2, errors2, _ = validate_config(bad)
    check("坏时段拒绝保存", any("quiet_hours" in e for e in errors2), errors2)
    good = copy.deepcopy(BASE)
    good["quiet_hours"] = {"enabled": True, "ranges": ["23:00-07:00"]}
    out3, errors3, _ = validate_config(good)
    check("合法时段保留", out3["quiet_hours"]["enabled"] is True
          and out3["quiet_hours"]["ranges"] == ["23:00-07:00"] and not errors3,
          (out3.get("quiet_hours"), errors3))


def test_reasoning_repair_preserved():
    """管理页保存若不带 reasoning_repair，不能把已打开的开关关掉（01:04 事故）。"""
    old = copy.deepcopy(BASE)
    old["reasoning_repair"] = {"enabled": True}
    out, errors, _ = validate_config(copy.deepcopy(BASE), old_cfg=old)
    check("缺字段保留旧值 True", out["reasoning_repair"]["enabled"] is True
          and not errors, (out.get("reasoning_repair"), errors))
    # 显式传 false 仍可关闭
    raw = copy.deepcopy(BASE)
    raw["reasoning_repair"] = {"enabled": False}
    out2, errors2, _ = validate_config(raw, old_cfg=old)
    check("显式 false 生效", out2["reasoning_repair"]["enabled"] is False
          and not errors2, (out2.get("reasoning_repair"), errors2))
    # 无旧配置时默认关闭
    out3, errors3, _ = validate_config(copy.deepcopy(BASE))
    check("无旧配置默认关闭", out3["reasoning_repair"]["enabled"] is False
          and not errors3, (out3.get("reasoning_repair"), errors3))


def test_kind_rename_migration():
    """kind 彻底统一：旧 zhanlu/zhanlu1 迁移到 zhanlu_kilo/zhanlu，且幂等。"""
    from config_editor import normalize_legacy_kinds, KIND_SCHEMA
    old = {
        "channels": [
            {"id": "zhanlu-kilo", "kind": "zhanlu", "name": "Kilo"},
            {"id": "zhanlu", "kind": "zhanlu1", "name": "直连"},
            {"id": "web", "kind": "web", "name": "网页"},
        ],
    }
    cfg, changed = normalize_legacy_kinds(copy.deepcopy(old))
    check("旧配置触发迁移", changed is True)
    kinds = {c["id"]: c["kind"] for c in cfg["channels"]}
    check("Kilo 旧 kind → zhanlu_kilo", kinds["zhanlu-kilo"] == "zhanlu_kilo", kinds)
    check("直连旧 kind → zhanlu", kinds["zhanlu"] == "zhanlu", kinds)
    check("其它通道不动", kinds["web"] == "web", kinds)
    check("迁移写 kind_schema", cfg.get("kind_schema") == KIND_SCHEMA, cfg.get("kind_schema"))
    # 幂等：再迁移一次不改变，也不会把新直连 zhanlu 误迁成 zhanlu_kilo
    cfg2, changed2 = normalize_legacy_kinds(copy.deepcopy(cfg))
    check("迁移幂等", changed2 is False
          and {c["id"]: c["kind"] for c in cfg2["channels"]} == kinds)

    # 新命名配置通过校验后必须保留 kind_schema，防止下次加载把直连当旧 Kilo 再迁一次
    new_raw = {
        "channels": [
            {"id": "zhanlu-kilo", "kind": "zhanlu_kilo", "name": "Kilo"},
            {"id": "zhanlu", "kind": "zhanlu", "name": "直连", "gateway": ""},
        ],
    }
    out, errs, _ = validate_config(new_raw)
    check("新 kind 校验通过", not errs, errs)
    check("保存结果带 kind_schema", out.get("kind_schema") == KIND_SCHEMA, out.get("kind_schema"))
    out2, changed3 = normalize_legacy_kinds(copy.deepcopy(out))
    # validate_config 会按优先级重排通道，这里按 id 比对，不依赖顺序
    check("保存后再加载不会再迁移", changed3 is False
          and {c["id"]: c["kind"] for c in out2["channels"]}
          == {"zhanlu-kilo": "zhanlu_kilo", "zhanlu": "zhanlu"},
          {c["id"]: c["kind"] for c in out2["channels"]})

    # 内置保护覆盖两个新 kind：删除拦截
    old_new = copy.deepcopy(new_raw)
    old_new["kind_schema"] = KIND_SCHEMA
    del_cfg = copy.deepcopy(old_new)
    del_cfg["channels"] = [c for c in del_cfg["channels"] if c["kind"] != "zhanlu"]
    _, errs_d, _ = validate_config(del_cfg, old_cfg=old_new)
    check("删除 zhanlu（直连）被拦截", any("内置通道" in e for e in errs_d), errs_d)
    del_kilo = copy.deepcopy(old_new)
    del_kilo["channels"] = [c for c in del_kilo["channels"] if c["kind"] != "zhanlu_kilo"]
    _, errs_k, _ = validate_config(del_kilo, old_cfg=old_new)
    check("删除 zhanlu_kilo 被拦截", any("内置通道" in e for e in errs_k), errs_k)


if __name__ == "__main__":
    test_validate()
    test_merge()
    test_save_mask()
    test_protected_and_pool()
    test_masked_keys_preserved()
    test_quiet_hours()
    test_reasoning_repair_preserved()
    test_kind_rename_migration()
    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
