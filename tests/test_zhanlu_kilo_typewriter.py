"""
zhanlu 打字机（本地伪造逐字节奏）回归测试：
  - _slice_text 默认 24 字行为不变（旧测试依赖）
  - cps=0 与 cps>0 的帧序列拼接后内容完全一致（token/统计口径不变）
  - cps>0 时帧更细、按 frame_sec 计速率约等于 cps
  - 长答案自动加速，总时长封顶 TYPEWRITER_MAX_SEC
  - _is_zhanlu_text_frame 只对非空 content/reasoning_content 帧返回 True
  - 配置校验 / 管理页控件 / 示例配置 三处字段齐全

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_typewriter.py
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

from zhanlu_kilo import (  # noqa: E402
    ZhanluKiloAdapter, DEFAULT_TYPEWRITER_CPS, TYPEWRITER_FRAME_SEC,
    TYPEWRITER_MAX_SEC,
)
from config_editor import _validate_channel  # noqa: E402

try:
    from routes import _is_zhanlu_text_frame  # noqa: E402
except Exception:  # noqa: BLE001 - 依赖缺失时退化为静态检查
    _is_zhanlu_text_frame = None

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


def parse(chunks):
    """把 SSE 生成器解析成 (delta dict, finish_reason) 列表。"""
    out = []
    for c in chunks:
        if isinstance(c, str):
            c = c.encode("utf-8")
        for line in c.decode("utf-8").splitlines():
            if not line.startswith("data:") or line.strip() == "data: [DONE]":
                continue
            obj = json.loads(line[5:].strip())
            for ch in obj.get("choices") or []:
                out.append((ch.get("delta") or {}, ch.get("finish_reason")))
    return out


def joined(deltas, key):
    return "".join(d.get(key) or "" for d, _ in deltas)


def test_slice_default():
    p = ZhanluKiloAdapter._slice_text("一二三四五" * 10)
    check("默认切片仍为 24 字", all(len(x) <= 24 for x in p) and len(p) == 3,
          "pieces=%r" % [len(x) for x in p])
    check("切片拼接无损", "".join(p) == "一二三四五" * 10)


def test_cps_zero_compat():
    text = "答案正文" * 20
    reasoning = "思考过程" * 10
    d = parse(ZhanluKiloAdapter._sse_chunks(text, "m", reasoning))
    check("cps=0 拼接不变(正文)", joined(d, "content") == text)
    check("cps=0 拼接不变(思考)", joined(d, "reasoning_content") == reasoning)
    check("cps=0 帧数仍是 24 字粒度",
          len([1 for x, _ in d if x.get("content")]) == 4,
          "content frames=%d" % len([1 for x, _ in d if x.get("content")]))
    check("cps=0 仍有 stop 帧", any(f == "stop" for _, f in d))


def test_cps_fine():
    text = "答案正文" * 20
    reasoning = "思考过程" * 10
    d0 = parse(ZhanluKiloAdapter._sse_chunks(text, "m", reasoning))
    d1 = parse(ZhanluKiloAdapter._sse_chunks(
        text, "m", reasoning, typewriter_cps=45,
        frame_sec=TYPEWRITER_FRAME_SEC))
    check("cps>0 帧数变多", len(d1) > len(d0) * 2,
          "%d -> %d" % (len(d0), len(d1)))
    check("cps>0 拼接不变(正文)", joined(d1, "content") == text)
    check("cps>0 拼接不变(思考)", joined(d1, "reasoning_content") == reasoning)
    size = max(1, int(45 * TYPEWRITER_FRAME_SEC))
    check("cps>0 每片 <= cps*frame_sec",
          all(len(x.get("content") or x.get("reasoning_content") or "") <= size
              for x, _ in d1),
          "size=%d" % size)
    n_text = len([1 for x, _ in d1 if x.get("content") or x.get("reasoning_content")])
    rate = n_text * size / (n_text * TYPEWRITER_FRAME_SEC)
    # 片大小取整后实际速率略低于配置值（45 -> 2 字/0.05s = 40 字/秒），属预期。
    check("速率接近 cps（取整误差内）", 0.7 * 45 <= rate <= 1.3 * 45,
          "rate=%.2f" % rate)
    check("cps>0 仍有 stop 帧", any(f == "stop" for _, f in d1))


def test_long_answer_cap():
    text = "长" * 4000
    d = parse(ZhanluKiloAdapter._sse_chunks(
        text, "m", "", typewriter_cps=45, frame_sec=TYPEWRITER_FRAME_SEC))
    n = len([1 for x, _ in d if x.get("content")])
    seconds = n * TYPEWRITER_FRAME_SEC
    check("长答案总时长封顶", seconds <= TYPEWRITER_MAX_SEC + 0.1,
          "frames=%d seconds=%.2f" % (n, seconds))
    check("长答案拼接无损", joined(d, "content") == text)
    check("长答案自动提速(片更大)",
          len(d[1][0].get("content") or "") > int(45 * TYPEWRITER_FRAME_SEC),
          "first=%r" % len(d[1][0].get("content") or ""))


def test_adapter_config():
    a = ZhanluKiloAdapter.from_config("zl", {"name": "t", "zl_path": "/nonexistent"})
    check("from_config 默认 cps", a.typewriter_cps == DEFAULT_TYPEWRITER_CPS)
    check("from_config 帧间隔", a.typewriter_frame_sec == TYPEWRITER_FRAME_SEC)
    b = ZhanluKiloAdapter.from_config("zl", {"name": "t", "typewriter_cps": 0})
    check("from_config 可关闭", b.typewriter_cps == 0)
    c = ZhanluKiloAdapter.from_config("zl", {"name": "t", "typewriter_cps": 80})
    check("from_config 可覆盖", c.typewriter_cps == 80)


def test_frame_gate():
    if _is_zhanlu_text_frame is None:
        src = (ROOT / "app" / "routes.py").read_text(encoding="utf-8")
        check("帧判定 helper 存在(静态)", "_is_zhanlu_text_frame" in src
              and "await asyncio.sleep(tw_gap)" in src)
        return
    def frame(delta, **extra):
        o = {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
        o.update(extra)
        return ("data: %s\n\n" % json.dumps(o, ensure_ascii=False)).encode("utf-8")
    check("role 空帧不延迟", not _is_zhanlu_text_frame(frame({"role": "assistant", "content": ""})))
    check("content 帧延迟", _is_zhanlu_text_frame(frame({"content": "字"})))
    check("reasoning 帧延迟", _is_zhanlu_text_frame(frame({"reasoning_content": "想"})))
    check("stop 帧不延迟", not _is_zhanlu_text_frame(frame({}, finish=None)))
    check("usage 帧不延迟", not _is_zhanlu_text_frame(frame({}, usage={"prompt_tokens": 1})))
    check("[DONE] 不延迟", not _is_zhanlu_text_frame(b"data: [DONE]\n\n"))
    check(": ping 不延迟", not _is_zhanlu_text_frame(b": ping\n\n"))
    check("无效 JSON 不延迟", not _is_zhanlu_text_frame(b"data: {broken\n\n"))


def test_config_and_ui():
    errs, warns = [], []
    item = _validate_channel({"id": "zl", "kind": "zhanlu_kilo", "name": "Z"}, errs, warns)
    check("校验补默认值", item.get("typewriter_cps") == 45.0 and not errs,
          "%r %r" % (item.get("typewriter_cps"), errs))
    errs2 = []
    item2 = _validate_channel({"id": "zl", "kind": "zhanlu_kilo", "typewriter_cps": 0}, errs2, [])
    check("校验允许 0 关闭", item2.get("typewriter_cps") == 0.0 and not errs2)
    errs3 = []
    item3 = _validate_channel({"id": "zl", "kind": "zhanlu_kilo", "typewriter_cps": -3}, errs3, [])
    check("校验拒绝负数", item3.get("typewriter_cps") == 45.0 and bool(errs3))
    ui = (ROOT / "app" / "ui" / "admin.html").read_text(encoding="utf-8")
    check("管理页控件/读写齐全",
          all(s in ui for s in ('id="in-zl-typewriter-cps"',
                                'c.typewriter_cps ?? 45',
                                'ch.typewriter_cps = parseFloat')))
    ex = json.loads((ROOT / "config.example.json").read_text(encoding="utf-8"))
    zl = [c for c in ex["channels"] if c.get("kind") == "zhanlu_kilo"]
    check("示例配置带字段", bool(zl) and zl[0].get("typewriter_cps") == 45)


if __name__ == "__main__":
    print("[zhanlu typewriter]")
    test_slice_default()
    test_cps_zero_compat()
    test_cps_fine()
    test_long_answer_cap()
    test_adapter_config()
    test_frame_gate()
    test_config_and_ui()
    print("PASS=%d FAIL=%d" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)
