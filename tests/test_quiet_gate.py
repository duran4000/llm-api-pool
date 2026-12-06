"""安静时段判据回归（纯时钟，不打网络）。

覆盖：跨天区间 / 多区间 / 边界 / 坏配置按未启用 / invalid_ranges 透出 / describe。
运行：C:/Python314/python.exe tests/test_quiet_gate.py
"""
import datetime
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from quiet_gate import (describe, is_active, normalize_config,  # noqa: E402
                        parse_ranges)

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS  %s" % name)
    else:
        FAIL += 1
        print("  FAIL  %s  %s" % (name, detail))


def at(hour, minute=0):
    return datetime.datetime(2026, 12, 3, hour, minute)


def test_ranges():
    print("== Q1 区间解析 ==")
    valid, invalid = parse_ranges(["23:00-07:00", "11:30-12:30"])
    check("两个区间都解析", len(valid) == 2 and not invalid, (valid, invalid))
    valid, invalid = parse_ranges(["22:00", "24:00-07:00", "12:00-25:00", 123])
    check("坏输入全部进 invalid", not valid and len(invalid) == 4, (valid, invalid))
    check("字符串输入按单区间", parse_ranges("23:00-07:00")[0] == [(23 * 60, 7 * 60)],
          parse_ranges("23:00-07:00"))


def test_active():
    print("== Q2 时段判定 ==")
    cfg = {"quiet_hours": {"enabled": True, "ranges": ["23:00-07:00"]}}
    check("跨天：23:30 生效", is_active(cfg, at(23, 30)), cfg)
    check("跨天：06:59 生效", is_active(cfg, at(6, 59)), cfg)
    check("跨天：07:00 已结束", not is_active(cfg, at(7, 0)), cfg)
    check("跨天：22:59 未开始", not is_active(cfg, at(22, 59)), cfg)
    cfg2 = {"quiet_hours": {"enabled": True,
                            "ranges": ["11:30-12:30", "22:00-23:00"]}}
    check("多区间：12:00 生效", is_active(cfg2, at(12)), cfg2)
    check("多区间：13:00 不生效", not is_active(cfg2, at(13)), cfg2)
    check("多区间：22:30 生效", is_active(cfg2, at(22, 30)), cfg2)
    off = {"quiet_hours": {"enabled": False, "ranges": ["23:00-07:00"]}}
    check("关闭后不生效", not is_active(off, at(23, 30)), off)
    check("空配置不生效", not is_active({}, at(23, 30)))


def test_invalid():
    print("== Q3 坏配置按未启用 ==")
    c = normalize_config({"enabled": True, "ranges": ["22:00", "23:00-07:00"]})
    check("含坏区间即拉掉启用", c["enabled"] is False, c)
    check("合法区间仍保留", c["ranges"] == ["23:00-07:00"], c)
    check("非法原文透出", c["invalid_ranges"] == ["22:00"], c)
    check("坏配置下不生效", not is_active(
        {"quiet_hours": {"enabled": True, "ranges": c["invalid_ranges"]}}, at(23, 30)))
    d = describe({"quiet_hours": {"enabled": True, "ranges": ["23:00-07:00"]}},
                 at(23, 30))
    check("describe 带 active", d["active"] is True and d["enabled"] is True, d)
    d2 = describe({"quiet_hours": {"enabled": True, "ranges": ["24:00-07:00"]}},
                  at(23, 30))
    check("describe 报 invalid_ranges", d2["invalid_ranges"] == ["24:00-07:00"]
          and d2["active"] is False, d2)


if __name__ == "__main__":
    test_ranges()
    test_active()
    test_invalid()
    print("\n最终 %d PASS, %d FAIL" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
