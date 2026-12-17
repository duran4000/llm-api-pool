"""能力探测：一次性、带缓存；用量核验能识破「接受了但其实忽略」。"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))

from base import UpstreamError, UPSTREAM_UNAVAILABLE, UPSTREAM_REJECTED  # noqa: E402
from capability_probe import (CapabilityProbe, probe_body,  # noqa: E402
                              baseline_body, control_body, _INVALID_IMAGE_URL)

PASS = 0
FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        print("FAIL:", name, extra)


class FakeAdapter:
    def __init__(self, accept=(), kind="official", fail=None, fail_kinds=None,
                 deltas=None, usage=True, reject_data_image=False,
                 control_delta=None):
        self.kind = kind
        self.cid = "c1"
        self.accept = accept
        self.fail = fail
        self.fail_kinds = fail_kinds
        self.deltas = deltas or {}
        self.usage = usage
        self.reject_data_image = reject_data_image
        # control_delta: 对照组（非法 url）的 token 增量。默认 0（真解析图片的上游
        # 会拒绝非法 url，或至少不会把无效图算进去）。v4-pro 类误判传 128。
        self.control_delta = control_delta
        self.calls = []

    def supports_model(self, model):
        return True

    def chat(self, body, stream):
        parts = [p for p in body["messages"][0]["content"]
                 if p.get("type") != "text"]
        self.calls.append([p.get("type") for p in parts])
        if self.fail and (not self.fail_kinds
                          or any(p.get("type") in self.fail_kinds for p in parts)):
            raise self.fail
        is_control = any(
            p.get("type") == "image_url" and
            str(p.get("image_url", {}).get("url", "")) == _INVALID_IMAGE_URL
            for p in parts)
        for p in parts:
            if self.reject_data_image and p.get("type") == "image_url" \
                    and str(p.get("image_url", {}).get("url", "")).startswith("data:"):
                raise UpstreamError(UPSTREAM_REJECTED, "invalid params", status=400)
            if p.get("type") not in self.accept:
                raise UpstreamError(UPSTREAM_REJECTED,
                                    "multimodal input not supported", status=400)
        if is_control and self.control_delta is None:
            # 默认模拟真解析图片的上游：非法 url 被明确拒绝
            raise UpstreamError(UPSTREAM_REJECTED,
                                "Unsupported image_url format", status=400)
        delta = sum(self.deltas.get(p.get("type"), 0) for p in parts)
        if is_control and self.control_delta is not None:
            delta = self.control_delta
        usage = {"prompt_tokens": 10 + delta} if self.usage else {}
        return {"choices": [{"message": {"content": "x"}}]}, "m1", usage


def main():
    print("== C1 极小请求体 ==")
    img = probe_body("m1", "image")
    aud = probe_body("m1", "audio")
    base = baseline_body("m1")
    check("图片部件", img["messages"][0]["content"][1]["type"] == "image_url", img)
    check("音频部件", aud["messages"][0]["content"][1]["type"] == "input_audio", aud)
    check("基线为纯文本", len(base["messages"][0]["content"]) == 1, base)
    check("max_tokens=1", img["max_tokens"] == 1 and aud["max_tokens"] == 1, img)
    ctrl = control_body("m1", "image")
    check("对照组是非法 url",
          ctrl["messages"][0]["content"][1]["image_url"]["url"] == _INVALID_IMAGE_URL,
          ctrl)
    check("对照组结构同探针", len(ctrl["messages"][0]["content"]) == 2, ctrl)

    print("== C2 只标真正消费的模态 ==")
    probe = CapabilityProbe()
    a = FakeAdapter(accept=("image_url",), deltas={"image_url": 128})
    r = probe.detect(a, "m1", "c1")
    check("图像被标", r["capabilities"] == ["text", "image"], r)
    check("data URI 可用", r.get("image_data_uri") is True, r)
    check("音频被拒未标", r["results"]["audio"]["ok"] is False, r)
    check("基线+图像+对照+音频四次请求", len(a.calls) == 4, a.calls)

    print("== C3 缓存命中不重发，force 才重发 ==")
    r2 = probe.detect(a, "m1", "c1")
    check("缓存命中", r2.get("cached") is True, r2)
    check("缓存不联网", len(a.calls) == 4, a.calls)
    probe.detect(a, "m1", "c1", force=True)
    check("force 重发", len(a.calls) == 8, a.calls)

    print("== C4 web 通道跳过主动探测 ==")
    p2 = CapabilityProbe()
    web = FakeAdapter(kind="web")
    r3 = p2.detect(web, "m1", "c1")
    check("web 只标文本", r3["capabilities"] == ["text"], r3)
    check("web 不发请求", len(web.calls) == 0, web.calls)

    print("== C5 网络失败不误判、不写缓存 ==")
    p3 = CapabilityProbe()
    bad = FakeAdapter(fail=UpstreamError(UPSTREAM_UNAVAILABLE, "timeout"))
    r4 = p3.detect(bad, "m1", "c1")
    check("探测失败", r4["ok"] is False, r4)
    check("不写缓存", p3.get("m1", "c1") is None, r4)
    check("不把能力判没", r4["capabilities"] == ["text"], r4)

    print("== C6 MobileWork 的 400 算明确拒绝 ==")
    p5 = CapabilityProbe()
    mobile = FakeAdapter(accept=("image_url",), deltas={"image_url": 12},
                         fail_kinds=("input_audio",),
                         fail=UpstreamError(UPSTREAM_UNAVAILABLE,
                                            "不支持的消息部件类型", status=400))
    r5 = p5.detect(mobile, "m1", "c1")
    check("探测成功完成", r5["ok"] is True, r5)
    check("400 判为不支持", r5["results"]["audio"]["accepted"] is True, r5)
    check("留下缓存", p5.get("m1", "c1") is not None, r5)

    print("== C7 MiniMax：200 但 token 没增加 => 忽略，不标 ==")
    p6 = CapabilityProbe()
    mini = FakeAdapter(accept=("image_url", "input_audio"),
                       deltas={"image_url": 128, "input_audio": 0})
    r6 = p6.detect(mini, "MiniMax-M3", "minimax")
    check("只标文本+图形", r6["capabilities"] == ["text", "image"], r6)
    check("音频未被误标", r6["results"]["audio"]["ok"] is False, r6)
    check("给出用量原因", "未增加" in r6["results"]["audio"]["detail"], r6)

    print("== C8 data URI 被拒后自动改试公开 PNG URL ==")
    p7 = CapabilityProbe()
    mm = FakeAdapter(accept=("image_url",), deltas={"image_url": 128},
                     reject_data_image=True)
    r7 = p7.detect(mm, "MiniMax-M3", "minimax")
    check("图形仍被标", r7["capabilities"] == ["text", "image"], r7)
    check("确实重发了图片请求", len(mm.calls) >= 3, mm.calls)
    check("记录只收 URL", r7.get("image_data_uri") is False, r7)

    print("== C9 上游不给 usage 时退化为接受即算 ==")
    p8 = CapabilityProbe()
    no_usage = FakeAdapter(accept=("image_url",), deltas={"image_url": 5},
                           usage=False)
    r8 = p8.detect(no_usage, "m1", "c1")
    check("图形被标", r8["capabilities"] == ["text", "image"], r8)
    check("注明无 usage", "无 usage" in r8["results"]["image"]["detail"], r8)

    print("== C10 不同供应商各自缓存 ==")
    p4 = CapabilityProbe()
    a1 = FakeAdapter(accept=("image_url",), deltas={"image_url": 5})
    p4.detect(a1, "m1", "c1")
    a2 = FakeAdapter(accept=("image_url",), deltas={"image_url": 5})
    p4.detect(a2, "m1", "c2")
    check("另一供应商仍探测", len(a2.calls) == 4, a2.calls)

    print("== C11 v4-pro 型误判：token 涨但非法 url 同样涨 => 不标图片 ==")
    p9 = CapabilityProbe()
    v4 = FakeAdapter(accept=("image_url",), deltas={"image_url": 5},
                     control_delta=5)  # 对照组和真实样本用量完全一样
    r9 = p9.detect(v4, "deepseek-v4-pro", "deepseek-api")
    check("图片未被误标", r9["capabilities"] == ["text"], r9)
    check("注明当文本读", "当文本读" in r9["results"]["image"]["detail"],
          r9["results"]["image"]["detail"])
    check("仍记录用量", r9["results"]["image"]["prompt_tokens"] == 15,
          r9["results"]["image"])

    print("== C12 上游故障型 4xx 不得覆盖能力 ==")
    fault = UpstreamError(
        UPSTREAM_UNAVAILABLE,
        '上游 MobileWork 返回 HTTP 400：{"error":{"code":"MW104030003",'
        '"httpStatus":503,"message":"Model HTTP 503"}}', status=400)
    p10 = CapabilityProbe()
    broken = FakeAdapter(accept=("image_url",), fail=fault)
    r10 = p10.detect(broken, "dsv4.1-flash", "mobilework")
    check("故障期返回 ok:False", r10["ok"] is False, r10)
    check("故障期不缓存", p10.get("dsv4.1-flash", "mobilework") is None)
    check("注明基线失败", "基线请求失败" in r10["detail"], r10["detail"])
    p11 = CapabilityProbe()
    mid = FakeAdapter(accept=("image_url",), fail=fault,
                      fail_kinds=("image_url",))
    r11 = p11.detect(mid, "dsv4.1-flash", "mobilework")
    check("中途故障返回 ok:False", r11["ok"] is False, r11)
    check("中途故障不缓存", p11.get("dsv4.1-flash", "mobilework") is None)
    check("注明无法完成", "无法完成" in r11["detail"], r11["detail"])
    # 真正明确拒绝的形态仍按旧口径判为不支持
    p12 = CapabilityProbe()
    real_reject = FakeAdapter(accept=())
    r12 = p12.detect(real_reject, "m1", "c1")
    check("明确拒绝仍是 ok:True", r12["ok"] is True, r12)
    check("明确拒绝只标 text", r12["capabilities"] == ["text"], r12)

    print("== C13 zhanlu 直连采信官方 modalities.input（不发极小请求）==")

    class FakeMetaAdapter:
        def __init__(self, kind, info, fail=None):
            self.kind = kind
            self.cid = "zhanlu"
            self.info = info
            self.fail = fail
            self.chat_calls = 0
            self.meta_asked = []

        def meta_for(self, model):
            self.meta_asked.append(model)
            if self.fail:
                raise self.fail
            return self.info

        def chat(self, body, stream):
            self.chat_calls += 1
            raise AssertionError("不应发极小请求")

    info_full = {"input": {"text": True, "image": True,
                            "audio": False, "video": False, "pdf": False}}
    p13 = CapabilityProbe()
    direct = FakeMetaAdapter("zhanlu", info_full)
    r13 = p13.detect(direct, "deepseek-v4.1-flash", "zhanlu")
    check("直连能力 ok:True", r13["ok"] is True, r13)
    check("直连能力=文本+图形", r13["capabilities"] == ["text", "image"], r13)
    check("直连未发极小请求", direct.chat_calls == 0, direct.chat_calls)
    check("直连查了 meta_for", direct.meta_asked == ["deepseek-v4.1-flash"], direct.meta_asked)
    check("直连注明官方元数据", "官方元数据" in r13["detail"], r13["detail"])
    check("直连 image_data_uri 标 True", r13.get("image_data_uri") is True, r13)
    check("直连 detail 来源为直连", "直连" in r13["detail"], r13["detail"])

    p14 = CapabilityProbe()
    direct_text = FakeMetaAdapter("zhanlu", {"input": {"text": True}})
    r14 = p14.detect(direct_text, "glm-5.3", "zhanlu")
    check("纯文本模型只标 text", r14["capabilities"] == ["text"], r14)
    check("image_data_uri None", r14.get("image_data_uri") is None, r14)

    p15 = CapabilityProbe()
    direct_none = FakeMetaAdapter("zhanlu", None)
    r15 = p15.detect(direct_none, "no-such", "zhanlu")
    check("元数据缺失时 ok:False", r15["ok"] is False, r15)
    check("元数据缺失不缓存", p15.get("no-such", "zhanlu") is None, r15)
    check("元数据缺失按基线失败处理", "基线请求失败" in r15["detail"], r15.get("detail"))

    p16 = CapabilityProbe()
    direct_kilo = FakeMetaAdapter("zhanlu_kilo", info_full)
    r16 = p16.detect(direct_kilo, "m1", "zhanlu-kilo")
    check("zhanlu_kilo 仍走官方元数据", r16["ok"] is True
          and r16["capabilities"] == ["text", "image"], r16)
    check("zhanlu_kilo 文案仍为 zl /provider", "zl /provider" in r16["detail"],
          r16["detail"])

    print("\n=== %d passed, %d failed ===" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
