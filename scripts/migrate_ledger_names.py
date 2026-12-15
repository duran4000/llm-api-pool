"""一次性迁移：token_ledger.json 里 zhanlu 通道的历史模型名去掉通道前缀。

只改 by_model 的键与 model 字段，数值累加合并、总量字段一字不动。
幂等：重复执行不会产生新变化。用完可删。
"""
import copy
import json
import os
import shutil

P = os.path.expandvars(r"%APPDATA%/llm-api-pool/logs/token_ledger.json")
FIELDS = ("prompt_tokens", "completion_tokens",
          "estimated_prompt_tokens", "estimated_completion_tokens")
TOTALS = FIELDS + ("updated_at",)


def key(model, channel):
    return json.dumps([model, channel], ensure_ascii=False, separators=(",", ":"))


def main():
    shutil.copy2(P, P + ".bak_before_model_rename_20261215_1550")
    d = json.load(open(P, encoding="utf-8"))
    before = copy.deepcopy(d)
    out = {}
    for k, row in d["by_model"].items():
        model, channel = row.get("model"), row.get("channel")
        if channel == "zhanlu" and model.startswith(channel + "-"):
            model = model[len(channel) + 1:]
            row = dict(row)
            row["model"] = model
            k = key(model, channel)
        if k in out:
            dest = out[k]
            for f in FIELDS:
                dest[f] = int(dest.get(f, 0) or 0) + int(row.get(f, 0) or 0)
            firsts = [v for v in (dest.get("first_at", 0.0), row.get("first_at", 0.0)) if v]
            dest["first_at"] = min(firsts) if firsts else 0.0
            dest["last_at"] = max(dest.get("last_at", 0.0) or 0.0,
                                  row.get("last_at", 0.0) or 0.0)
        else:
            out[k] = row
    d["by_model"] = out
    for f in TOTALS:
        assert d[f] == before[f], f
    with open(P + ".tmp", "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False)
    os.replace(P + ".tmp", P)

    after = json.load(open(P, encoding="utf-8"))
    print("zhanlu 明细:")
    for k, v in after["by_model"].items():
        if v["channel"] == "zhanlu":
            print(" ", k, v["prompt_tokens"], v["completion_tokens"])
    print("总量不变 =", all(after[f] == before[f] for f in TOTALS))
    print("明细 token 合计不变 =",
          sum(v["prompt_tokens"] for v in before["by_model"].values())
          == sum(v["prompt_tokens"] for v in after["by_model"].values()),
          sum(v["completion_tokens"] for v in before["by_model"].values())
          == sum(v["completion_tokens"] for v in after["by_model"].values()))
    legacy = [k for k in after["by_model"] if k.startswith('["zhanlu-')]
    print("残留旧名行数 =", len(legacy))


if __name__ == "__main__":
    main()
