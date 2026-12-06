"""reasoning_content 丢失环节的时序诊断。

原理：把每一轮"桥接送出去的 assistant"和下一轮"客户端发回来的同一条 assistant"
用**内容指纹**配对。若同一指纹在 out 侧带 rc、在 in 侧 rc 消失，即可证明 rc 是在
"客户端收到响应 → 存进会话历史"这一环丢的，而不是桥接层或上游。

只记指纹与 rc 长度，不记正文/token，避免泄露。

日志 logs/rc_trace.jsonl 两种行：
  {"phase":"out","fp":..., "rc_len":..., ...}   本轮响应里 assistant 的指纹与 rc 长度
  {"phase":"in","error":..., "lost":[...], ...} 报错请求里，命中"发出时有 rc、发回时没了"的指纹

运行：由 routes.py 调用，不单独启动。
"""
import hashlib
import json
import time
from pathlib import Path

RC_TRACE_PATH = Path(__file__).resolve().parent.parent / "logs" / "rc_trace.jsonl"


def _as_text(x):
    if isinstance(x, str):
        return x
    if isinstance(x, list):
        # 多模态 content 段（type/text），只取 text 参与指纹，稳定且不含图片数据
        return "".join(str(p.get("text") or "") for p in x
                       if isinstance(p, dict))
    return "" if x is None else str(x)


def fingerprint(content, tool_calls=None):
    """assistant 消息内容指纹：content 文本 + 工具调用的 id/name。不记正文。"""
    parts = [_as_text(content)]
    for tc in (tool_calls or []):
        if isinstance(tc, dict):
            fn = tc.get("function") or {}
            parts.append(str(tc.get("id") or "") + "|" + str(fn.get("name") or ""))
    raw = "\x1f".join(parts)
    return hashlib.sha256(raw.encode("utf-8", "replace")).hexdigest()[:16]


def request_view(messages):
    """请求历史里的 assistant 快照：{fp, rc}（rc: None=缺, 0=空串, >0=长度）。"""
    rows = []
    for m in (messages or []):
        if not isinstance(m, dict) or str(m.get("role") or "") != "assistant":
            continue
        rc = m.get("reasoning_content")
        rows.append({
            "fp": fingerprint(m.get("content"), m.get("tool_calls")),
            "rc": (None if rc is None else
                   (len(rc) if isinstance(rc, str) else -1)),
        })
    return rows


def response_view(message):
    """响应侧 assistant 快照：{fp, rc_len}。message 是 OpenAI choices[0].message。"""
    m = message or {}
    rc = m.get("reasoning_content")
    return {
        "fp": fingerprint(m.get("content"), m.get("tool_calls")),
        "rc_len": (len(rc) if isinstance(rc, str) else 0),
    }


def record(path, rec):
    """追加一行，失败静默（诊断不影响主链路）。"""
    try:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:  # noqa: BLE001
        pass


def read_outs(path, limit=800):
    """读回最近 N 条 out 记录，建 fp -> 最大 rc_len 索引。"""
    best = {}
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()[-limit:]
        for line in lines:
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("phase") != "out":
                continue
            fp, n = r.get("fp"), int(r.get("rc_len") or 0)
            if fp and n > best.get(fp, 0):
                best[fp] = n
    except Exception:  # noqa: BLE001
        pass
    return best


def analyze(path, request_rows, error=""):
    """对照请求快照与历史 out 记录，返回"发出时有 rc、发回时没了"的指纹列表。"""
    outs = read_outs(path)
    lost = []
    for r in (request_rows or []):
        if r.get("rc") is None and outs.get(r.get("fp"), 0) > 0:
            lost.append({"fp": r["fp"], "sent_rc_len": outs[r["fp"]]})
    return lost
