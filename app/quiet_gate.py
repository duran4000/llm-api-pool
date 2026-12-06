"""安静时段（主动检测不打扰、统计不变化）
==========================================
在 quiet_hours.ranges 覆盖的时段里，供应商可达性探测和模型清单核对 / 极小探测
**整轮跳过**：不发请求、不改状态、不累计健康度 / 响应时长 / 成功率。
真实客户端调用属于业务流量而非检测，照常计入统计。

判据只用本机时钟，不联网；配置热重载后现读 config.json，不需要重启服务。
坏配置（如 "22:00" / "24:00-07:00" / 非列表）按未启用处理，并通过
invalid_ranges 暴露给管理页——宁可不生效，也不要静默地把白天当安静时段。

配置段（config.quiet_hours）：
  enabled  bool    默认 False
  ranges   list    如 ["23:00-07:00"]，支持跨天；多个区间用多个元素
"""
import datetime

DEFAULT_CONFIG = {"enabled": False, "ranges": ["23:00-07:00"]}

_TRUE = ("1", "true", "yes", "on", "y", "是")


def _clock(text):
    parts = str(text).strip().split(":")
    if len(parts) != 2:
        raise ValueError("时段必须是 HH:MM")
    h, m = int(parts[0]), int(parts[1])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError("时分超出范围")
    return h * 60 + m


def _parse_one(text):
    if not isinstance(text, str) or "-" not in text:
        return None
    left, right = text.split("-", 1)
    try:
        start, end = _clock(left), _clock(right)
    except (ValueError, TypeError):
        return None
    return (start, end)


def parse_ranges(raw):
    """返回 (合法区间[(start_min, end_min)], 非法输入原文列表)。"""
    if isinstance(raw, str):
        raw = [raw]
    if raw is None:
        raw = list(DEFAULT_CONFIG["ranges"])
    if not isinstance(raw, list):
        return [], []
    valid, invalid = [], []
    for item in raw:
        parsed = _parse_one(item)
        if parsed is None:
            invalid.append(str(item).strip())
        else:
            valid.append(parsed)
    return valid, invalid


def _fmt(start, end):
    return "%02d:%02d-%02d:%02d" % (start // 60, start % 60, end // 60, end % 60)


def normalize_config(raw):
    """归一化为 {enabled, ranges, invalid_ranges}；坏区间一律拉掉启用开关。"""
    if not isinstance(raw, dict):
        raw = {}
    enabled = raw.get("enabled", DEFAULT_CONFIG["enabled"])
    if isinstance(enabled, str):
        enabled = enabled.strip().lower() in _TRUE
    elif not isinstance(enabled, bool):
        enabled = False
    ranges, invalid = parse_ranges(raw.get("ranges", DEFAULT_CONFIG["ranges"]))
    if invalid:
        enabled = False
    return {
        "enabled": bool(enabled),
        "ranges": [_fmt(a, b) for a, b in ranges],
        "invalid_ranges": invalid,
    }


def is_active(config=None, now=None):
    """当前是否处于安静时段。config 是整个 config.json（读 quiet_hours 段）。"""
    cfg = normalize_config((config or {}).get("quiet_hours"))
    if not cfg["enabled"] or not cfg["ranges"]:
        return False
    now = now or datetime.datetime.now()
    minute = now.hour * 60 + now.minute
    for start, end in parse_ranges(cfg["ranges"])[0]:
        if start <= end:
            if start <= minute < end:
                return True
        elif minute >= start or minute < end:  # 跨天，如 23:00-07:00
            return True
    return False


def describe(config=None, now=None):
    cfg = normalize_config((config or {}).get("quiet_hours"))
    cfg["active"] = is_active(config, now)
    return cfg
