"""链首失败/降级诊断：记录每个候选通道调用失败的原始原因。

背景：auto-router 链首失败 → 自动降到下一通道时，最近请求只记最终成功那条，
中间失败的原因不落盘；事后只能看到「降级自 X」，查不到 X 为什么失败。
本模块在每次候选调用失败时追加一条快照，供事后定位。

只记错误文本（脱敏+截断）、模型/通道名、耗时，不记请求正文/token。
日志 logs/chain_fail_trace.jsonl，由 routes.py 调用，不单独启动。
"""
import json
import re
import time
from pathlib import Path

CHAIN_FAIL_PATH = Path(__file__).resolve().parent.parent / "logs" / "chain_fail_trace.jsonl"

# 上游错误里偶尔会带请求头/密钥，写盘前抹掉常见 key 形态
_KEY_RE = re.compile(r"(sk-[A-Za-z0-9_-]{6,}|Bearer\s+[A-Za-z0-9._-]{6,})", re.I)


def _safe_error(text, limit=400):
    s = str(text or "")
    s = _KEY_RE.sub("***", s)
    return s[:limit]


def record(path=CHAIN_FAIL_PATH, **fields):
    """追加一条失败快照。写盘失败不能影响请求，调用方也会再包一层 try。"""
    payload = {"ts": time.time(), "time": time.strftime("%H:%M:%S")}
    payload.update(fields)
    if "error" in payload:
        payload["error"] = _safe_error(payload["error"])
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")
    return payload


def read(path=CHAIN_FAIL_PATH):
    """读出全部快照（坏行跳过），供测试与事后分析。"""
    p = Path(path)
    if not p.exists():
        return []
    rows = []
    for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except Exception:  # noqa: BLE001
            continue
    return rows
