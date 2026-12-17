"""硬规矩回归：重置性能统计永不触碰 token 统计。"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app", "adapters"))

from base import Adapter  # noqa: E402


class _CfgAdapter(Adapter):
    kind = "test"

    def chat(self, body, stream=False):
        return {}, "", {}


def test_reset_stats_keeps_tokens():
    a = _CfgAdapter(cid="t", name="t", priority=1)
    a.record(True, latency=0.5, prompt_tokens=1234, completion_tokens=56)
    s0 = a.stats()
    assert s0["prompt_tokens"] == 1234
    assert s0["completion_tokens"] == 56

    a.reset_stats()
    s1 = a.stats()
    # 性能清零
    assert s1["ok"] == 0 and s1["fail"] == 0
    assert s1["success_rate"] is None
    assert s1["total_latency"] == 0.0
    # token 保留
    assert s1["prompt_tokens"] == 1234, "重置性能统计不得清 prompt token"
    assert s1["completion_tokens"] == 56, "重置性能统计不得清 completion token"
    print("OK reset_stats keeps tokens")


def test_reset_stats_accumulates_tokens_after_reset():
    a = _CfgAdapter(cid="t2", name="t2", priority=1)
    a.record(True, prompt_tokens=100, completion_tokens=10)
    a.reset_stats()
    a.record(False, prompt_tokens=50, completion_tokens=5)
    s = a.stats()
    assert s["prompt_tokens"] == 150
    assert s["completion_tokens"] == 15
    assert s["fail"] == 1 and s["ok"] == 0
    print("OK tokens accumulate across reset")


def test_model_probe_zhanlu_kilo_registered():
    import model_probe
    assert "zhanlu_kilo" in model_probe._PROBES, "zhanlu_kilo 必须注册模型探测，否则清单核对计为失败"
    assert "zhanlu" in model_probe._PROBES, "zhanlu（直连）必须注册模型探测"
    out, note, err = model_probe.probe_zhanlu_kilo({"kind": "zhanlu_kilo", "id": "zhanlu-kilo"})
    assert not err, err
    ids = {m["id"] for m in out}
    # 2026-12-15 起与其他供应商一致：探测清单报裸名，对外由 @zhanlu 限定
    assert "deepseek-v4.1-flash" in ids
    assert "qwen3.6-35b-a3b" in ids
    assert not any(i.startswith("zhanlu") for i in ids), ids
    assert len(out) >= 5
    print("OK zhanlu probe registered, models=", len(out))


if __name__ == "__main__":
    test_reset_stats_keeps_tokens()
    test_reset_stats_accumulates_tokens_after_reset()
    test_model_probe_zhanlu_kilo_registered()
    print("ALL PASS")
