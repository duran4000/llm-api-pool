"""Token 历史累计账本测试（纯内存 + 临时文件，不碰线上日志）。

验证：累加、落盘/重启续接、坏文件容错、估算标记、重置。
运行：C:/Python314/python.exe tests/test_token_ledger.py
"""
import json
import os
import sys
import tempfile

APP = os.path.join(os.path.dirname(__file__), "..", "app")
sys.path.insert(0, APP)

from token_ledger import TokenLedger, _model_key  # noqa: E402

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS ", name)
    else:
        FAIL += 1
        print("  FAIL ", name, extra)


def main():
    path = os.path.join(tempfile.gettempdir(), "test_token_ledger.json")
    if os.path.exists(path):
        os.remove(path)

    print("== T1 纯内存账本（无 path） ==")
    mem = TokenLedger()
    mem.add(100, 20)
    mem.add(5, 3, estimated=True)
    s = mem.snapshot()
    check("prompt 累加", s["prompt_tokens"] == 105, s)
    check("completion 累加", s["completion_tokens"] == 23, s)
    check("总计", s["total_tokens"] == 128, s)
    check("估算单列", s["estimated_prompt_tokens"] == 5
          and s["estimated_completion_tokens"] == 3, s)
    check("零 token 不写", (mem.add(0, 0) or mem.snapshot()["total_tokens"]) == 128)

    print("== T2 落盘 + 重启续接 ==")
    a = TokenLedger(path=path)
    a.add(1000, 200)
    check("文件已生成", os.path.exists(path))
    on_disk = json.load(open(path, encoding="utf-8"))
    check("落盘字段正确", on_disk["prompt_tokens"] == 1000
          and on_disk["completion_tokens"] == 200, on_disk)
    b = TokenLedger(path=path)  # 模拟进程重启
    check("重启后累计数续上", b.snapshot()["total_tokens"] == 1200, b.snapshot())
    b.add(50, 10)
    c = TokenLedger(path=path)  # 模拟热重载后再次读取
    check("重启后继续累加", c.snapshot()["total_tokens"] == 1260, c.snapshot())

    print("== T3 坏文件容错 ==")
    with open(path, "w", encoding="utf-8") as f:
        f.write("{ not json")
    d = TokenLedger(path=path)
    check("坏文件按 0 起算", d.snapshot()["total_tokens"] == 0)
    d.add(7, 7)
    check("坏文件后仍能累加", TokenLedger(path=path).snapshot()["total_tokens"] == 14)

    print("== T4 重置 ==")
    c.reset()
    check("重置后归零", c.snapshot()["total_tokens"] == 0, c.snapshot())
    check("重置落盘", TokenLedger(path=path).snapshot()["total_tokens"] == 0)

    print("== T5 按模型 + 供应商明细 ==")
    m = TokenLedger()
    m.add(100, 20, model="MiniMax-M3", channel="minimax")
    m.add(5, 3, estimated=True, model="MiniMax-M3", channel="minimax")
    m.add(50, 10, model="dsv4.1-flash", channel="official")
    m.add(999, 0)  # 旧调用方：只记总量，不记明细
    s = m.snapshot()
    by = s["by_model"]
    k3 = _model_key("MiniMax-M3", "minimax")
    kf = _model_key("dsv4.1-flash", "official")
    check("明细按 model+cid 归集", set(by) == {k3, kf}, by)
    check("明细 prompt 累加", by[k3]["prompt_tokens"] == 105
          and by[k3]["completion_tokens"] == 23, by)
    check("明细合计字段", by[k3]["total_tokens"] == 128, by)
    check("明细估算单列", by[k3]["estimated_prompt_tokens"] == 5, by)
    check("明细时间区间", by[k3]["first_at"] <= by[k3]["last_at"], by)
    check("无维度调用不进明细", sum(r["total_tokens"] for r in by.values())
          < s["total_tokens"], s)

    print("== T6 明细落盘 / 重启 / 兼容旧账本 ==")
    p2 = os.path.join(tempfile.gettempdir(), "test_token_ledger_by_model.json")
    if os.path.exists(p2):
        os.remove(p2)
    x = TokenLedger(path=p2)
    x.add(10, 2, model="a@b", channel="cid")  # 模型名自带 @ 不串键
    x.add(7, 1, model="a", channel="b@cid")
    x.add(1000, 100)  # 历史总量：旧账本无明细的部分
    y = TokenLedger(path=p2)
    sy = y.snapshot()
    ka = _model_key("a@b", "cid")
    kb = _model_key("a", "b@cid")
    check("含 @ 的模型名不串键", ka != kb and set(sy["by_model"]) == {ka, kb},
          sy["by_model"])
    check("两条明细各自累加", sy["by_model"][ka]["prompt_tokens"] == 10
          and sy["by_model"][kb]["prompt_tokens"] == 7, sy["by_model"])
    check("总量含无明细部分", sy["total_tokens"] == 1120, sy)
    y.reset()
    check("重置清空明细", TokenLedger(path=p2).snapshot()["by_model"] == {})

    # 旧账本：没有 by_model / by_model 含坏条目，都不该挡住启动。
    with open(p2, "w", encoding="utf-8") as f:
        json.dump({"prompt_tokens": 42, "completion_tokens": 8,
                   "by_model": {"bad": {"model": "X"}, "x@y": "not-a-dict",
                                "arbitrary-key": {"model": "Z", "channel": "cid",
                                                  "prompt_tokens": 3,
                                                  "completion_tokens": 1}}}, f)
    old = TokenLedger(path=p2).snapshot()
    check("旧账本总量保留", old["total_tokens"] == 50, old)
    check("坏明细条目被忽略", set(old["by_model"]) == {_model_key("Z", "cid")}, old)
    check("磁盘旧键按 model+cid 规范化", _model_key("Z", "cid") in old["by_model"], old)

    print("\n结果: %d PASS, %d FAIL" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
