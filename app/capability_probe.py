"""
资源池模型能力探测（只在首次加入时发，结果缓存）
=================================================
能力标签（文本/图形/音频/视频）不是从模型名或 /models 清单猜的，
而是「给上游发一个带该模态部件的极小请求，看它是否真的被消费」。

触发时机：
  - 管理页把探测到的模型首次加入资源池时，自动探测一次；
  - 用户显式点「重测能力」时重探；
  - 按 (模型, 供应商) 内存缓存，命中后不再发请求；
  - 模型可用性检测（清单核对 / 成功率 / max_tokens=1 探测）**不会**触发能力探测。

判定不能只看 HTTP 200：MiniMax 实测会静默忽略 `input_audio` 并返回 200，
所以先用同样的纯文本请求取 prompt_tokens 基线，再对比带模态请求的用量；
只有用量明显增加才算「真处理了」。上游不返回 usage 时才退化为「接受即算」。
上游临时故障（含 MobileWork 把远端 5xx 包成 HTTP 400）一律算「没测出来」，
返回 ok:False，不缓存、不写盘，绝不把已有能力覆盖成纯文本。

默认只探 image / audio：这两个能稳定构造极小样本。
image 先试内联 data URI，被拒再试公开 PNG URL；样本本身必须合法，
否则会把「样本无效」误判成「不支持内联」（MiniMax 上踩过这个坑）。
video 没有可靠最小合法样本，仍以真实成功请求或手工配置为准。
web 通道有网页风控，一律跳过主动探测，只标 text。
"""
import base64
import io
import json
import re
import threading
import time
import wave

from base import UpstreamError, UPSTREAM_UNAVAILABLE

# 8x8 彩色 PNG（data URI 形态）。别用 1x1 透明图：MiniMax 会以
# invalid params 400 (2013) 拒绝这张「样本本身无效」的图，曾被误判成
# 「只收 http URL」，导致真实内联图片被错误分流。实测本样本 prompt_tokens +38。
_TINY_PNG = ("data:image/png;base64,"
             "iVBORw0KGgoAAAANSUhEUgAAAAgAAAAICAIAAABLbSncAAAAZ0lEQVR4nBWMQQ0A"
             "QAyDKmVSKmVSkFIpk1Ipl+NJCJIYYbECEXGiQhpm8LADQ4YbOkhmjM0aTMyZGmm"
             "ZxcsuLFlu6SL9Af7yEzgoSGGCw+brhAsN0jGHj70f57ijh1SmuGz/IuVKywPGe1"
             "gBBMfXVgAAAABJRU5ErkJggg==")
# 公开 PNG URL：作为 data URI 被拒后的对照样本
_PUBLIC_PNG = "https://www.python.org/static/img/python-logo.png"

_PROBE_TEXT = "Reply YES if you can perceive the attached content, otherwise reply NO."

# 无效图片对照组：结构完全相同，但 url 是一个明显不合法的字符串。
# 真支持图片的上游会拒绝它（DeepSeek flash: "Unsupported image_url format"；
# MiniMax: "image url must be http(s):// or data:..."）。
# 只把 image_url 对象当文本读的上游会照单全收且 token 增量相同（v4-pro 实测），
# 这时候「token 涨了」不能证明看了图片——需要对照组来区分。
_INVALID_IMAGE_URL = "not-a-url"


def _tiny_wav():
    """20ms 静音 PCM WAV，避免依赖外部素材文件。"""
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(8000)
        w.writeframes(b"\x00\x00" * 80)
    return "data:audio/wav;base64," + base64.b64encode(buf.getvalue()).decode("ascii")


# 每种模态的候选部件，按顺序尝试；前一个被明确拒绝就试下一个
_PART_CANDIDATES = {
    "image": [
        {"type": "image_url", "image_url": {"url": _TINY_PNG}},
        {"type": "image_url", "image_url": {"url": _PUBLIC_PNG}},
    ],
    "audio": [
        {"type": "input_audio",
         "input_audio": {"data": _tiny_wav().split(",", 1)[1], "format": "wav"}},
    ],
}


def _body(model, parts):
    return {
        "model": model,
        "messages": [{"role": "user", "content": parts}],
        "max_tokens": 1,
        "stream": False,
    }


def baseline_body(model):
    """纯文本基线，用来对比 prompt_tokens。"""
    return _body(model, [{"type": "text", "text": _PROBE_TEXT}])


def probe_body(model, kind, part=None):
    """构造带一种待验证模态的极小 chat 请求体。"""
    chosen = part if part is not None else _PART_CANDIDATES[kind][0]
    return _body(model, [{"type": "text", "text": _PROBE_TEXT}, chosen])


def control_body(model, kind):
    """对照组：与 probe_body 同结构，但图片 url 换成非法字符串。

    只用于 image：真解析图片的上游会拒绝非法 url，或用量显著不同；
    把 image_url 当文本读的上游，两次用量一样，据此识破误判。
    """
    part = json.loads(json.dumps(_PART_CANDIDATES[kind][0]))
    if kind == "image":
        part["image_url"]["url"] = _INVALID_IMAGE_URL
    return _body(model, [{"type": "text", "text": _PROBE_TEXT}, part])


def _prompt_tokens(resp):
    try:
        return int(resp[2].get("prompt_tokens"))
    except Exception:
        return None


# 上游临时故障的特征。MobileWork 会把远端 5xx 包成 HTTP 400 返回：
#   {"error":{"code":"MW104030003","httpStatus":503,...,"message":"Model HTTP 503"}}
# 只看外层 status=400 会把它误判成「明确不支持图片」，把已有的 text+image
# 覆盖成 text（2026-12-15 实测踩过：故障期重测后能力被清掉，image_data_uri
# 却残留 true）。识别这些特征后按「探测无法完成」处理，绝不写盘覆盖。
_UPSTREAM_5XX_RE = re.compile(
    r'"httpStatus"\s*:\s*5\d\d|httpStatus[^\d]{0,8}5\d\d'
    r'|HTTP\s*5\d\d|status_code[^\d]{0,8}5\d\d'
    r'|"code"\s*:\s*5\d\d', re.I)


def _upstream_failure(err):
    """是否为「上游临时不可用」而非「明确不支持该模态」。"""
    status = getattr(err, "status", None)
    if isinstance(status, int) and status >= 500:
        return True
    msg = str(getattr(err, "message", "") or err)
    low = msg.lower()
    return (bool(_UPSTREAM_5XX_RE.search(msg))
            or "socket hang up" in low
            or "upstream request failed" in low
            or "connection reset" in low)


def _rejected(err):
    """上游明确拒绝该请求形态（可据此判定「不支持这个部件形态」）。

    注意 MobileWork 适配器把 HTTP 400 也归到 UPSTREAM_UNAVAILABLE，
    所以优先看状态码：4xx（除鉴权/限流）都是「明确不支持」。
    但外层 400 里包着远端 5xx 时属于上游故障，必须先排除。
    """
    if _upstream_failure(err):
        return False
    if isinstance(err, UpstreamError):
        if err.status is not None:
            return 400 <= err.status < 500 and err.status not in (401, 403, 429)
        return err.kind != UPSTREAM_UNAVAILABLE
    msg = str(err).lower()
    return any(k in msg for k in ("not support", "unsupported", "invalid",
                                  "multimodal", "不支持", "无效"))


class CapabilityProbe:
    """一次性能力探测 + 内存缓存。线程安全，命中缓存不联网。"""

    def __init__(self):
        self._cache = {}
        self._lock = threading.Lock()

    @staticmethod
    def key(model, cid):
        return (str(model or "").strip(), str(cid or "").strip())

    def get(self, model, cid):
        with self._lock:
            hit = self._cache.get(self.key(model, cid))
            return dict(hit) if hit else None

    def detect(self, adapter, model, cid, force=False, kinds=None):
        """探测 capabilities；返回 {ok, capabilities, results, cached, ...}。

        capabilities 只包含确认「被上游消费」的模态（text 永远在内）。
        网络/鉴权/5xx 属于「没测出来」，不会把能力误标成不支持。
        """
        model = str(model or "").strip()
        cid = str(cid or "").strip() or getattr(adapter, "cid", "")
        key = self.key(model, cid)
        if not force:
            with self._lock:
                hit = self._cache.get(key)
            if hit:
                out = dict(hit)
                out["cached"] = True
                return out

        if getattr(adapter, "kind", "") == "web":
            out = {"ok": True, "model": model, "cid": cid,
                   "capabilities": ["text"], "results": {},
                   "image_data_uri": None,
                   "detail": "web 通道有风控，跳过主动探测",
                   "checked_at": time.time(), "cached": False}
            with self._lock:
                self._cache[key] = out
            return out

        # zhanlu_kilo 经 zl CLI 转发：适配器过去只取 text 部件，图片根本没送到上游，
        # 用极小请求 + prompt_tokens 判能力必然假阴性（还会真的起一个 Kilo 会话）。
        # zl serve /provider 已给出权威的 capabilities.input.*，直接采信。
        # zhanlu 直连同理：全量多模态探测每轮 4+ 分钟（每组都要走一次模型推理），
        # 且上游对非法 image_url / input_audio 回 HTTP 200 + null，不再靠极小请求，
        # 改用直连网关 /gateway/v1/model/info 的 modalities.input。
        kind = getattr(adapter, "kind", "")
        if kind in ("zhanlu_kilo", "zhanlu") and hasattr(adapter, "meta_for"):
            info = adapter.meta_for(model) or {}
            inp = info.get("input") or {}
            if inp:
                src = ("zl /provider capabilities.input" if kind == "zhanlu_kilo"
                       else "直连 /gateway/v1/model/info modalities.input")
                caps = ["text"] + [k for k in ("image", "audio", "video")
                                   if inp.get(k)]
                results = {k: {"ok": bool(inp.get(k)),
                               "accepted": bool(inp.get(k)),
                               "detail": "%s.%s=%s" % (src, k, bool(inp.get(k)))}
                           for k in ("image", "audio")}
                out = {"ok": True, "model": model, "cid": cid,
                       "capabilities": caps, "results": results,
                       "image_data_uri": True if inp.get("image") else None,
                       "detail": "按 %s 官方元数据判定（未发极小请求）"
                                 % ("zl /provider" if kind == "zhanlu_kilo"
                                    else "直连 /gateway/v1/model/info"),
                       "checked_at": time.time(), "cached": False}
                with self._lock:
                    self._cache[key] = out
                return out

        baseline = None
        try:
            baseline = _prompt_tokens(adapter.chat(baseline_body(model), stream=False))
        except Exception as e:  # noqa: BLE001
            if not _rejected(e):
                return {"ok": False, "model": model, "cid": cid,
                        "capabilities": ["text"], "results": {},
                        "detail": "基线请求失败：%s" % str(e)[:120],
                        "checked_at": time.time(), "cached": False}

        todo = [k for k in (kinds or ("image", "audio")) if k in _PART_CANDIDATES]
        results, caps = {}, ["text"]
        image_data_uri = None
        for kind in todo:
            last = {"ok": False, "detail": "无可用样本", "accepted": False}
            for idx, part in enumerate(_PART_CANDIDATES[kind]):
                try:
                    resp = adapter.chat(probe_body(model, kind, part), stream=False)
                except Exception as e:  # noqa: BLE001
                    if not _rejected(e):
                        # 探测本身失败（超时/鉴权/5xx），本轮结果不可信
                        return {"ok": False, "model": model, "cid": cid,
                                "capabilities": ["text"], "results": results,
                                "detail": "%s 探测无法完成：%s" % (kind, str(e)[:120]),
                                "checked_at": time.time(), "cached": False}
                    last = {"ok": False, "accepted": True,
                            "detail": str(e)[:160]}
                    continue
                tokens = _prompt_tokens(resp)
                delta = (tokens - baseline) if (baseline is not None and tokens is not None) else None
                consumed = delta is not None and delta >= 2
                detail = ""
                if kind == "image":
                    # 用量涨了也不一定是真看了图片：v4-pro 把 image_url 的 JSON
                    # 当文本读，data URI / 短字符串 / 非法 URL 三次都是 +5。
                    # 加同结构非法-url 对照，只有真实样本用量明显更高才算数。
                    ctrl_tokens = None
                    ctrl_rejected = False
                    try:
                        ctrl_resp = adapter.chat(control_body(model, kind), stream=False)
                        ctrl_tokens = _prompt_tokens(ctrl_resp)
                    except Exception as ce:  # noqa: BLE001
                        ctrl_rejected = _rejected(ce)
                    if delta is None:
                        # 无 usage 无法核验，维持旧的「接受即算」，但标注风险
                        consumed = True
                        detail = "上游接受；无 usage 可核验，仅按接受判定（未做对照组）"
                    elif ctrl_rejected:
                        # 上游明确拒绝非法 url -> 它真的在解析 url 字段
                        detail = "prompt_tokens +%d；非法 url 被拒，确认真实解析图片" % delta
                    elif ctrl_tokens is not None:
                        gap = tokens - ctrl_tokens
                        consumed = gap >= 8
                        detail = ("prompt_tokens +%d，但非法 url 同样 +%d（差 %d），"
                                  "上游把图片当文本读，未消费" % (delta, ctrl_tokens - baseline, gap)
                                  if not consumed else
                                  "prompt_tokens +%d，比非法 url 对照多 %d，确认消费图片" % (delta, gap))
                    else:
                        detail = "对照组未完成，仅按用量增量 +%d 判定" % delta
                elif delta is None:
                    consumed = True
                    detail = "上游接受；无 usage 可核验，仅按接受判定"
                else:
                    detail = ("prompt_tokens +%d，已实际消费该模态" % delta
                              if consumed else
                              "prompt_tokens 未增加（+%d），上游忽略了该模态" % delta)
                last = {"ok": consumed, "accepted": consumed, "detail": detail,
                        "prompt_tokens": tokens, "baseline_tokens": baseline}
                if consumed:
                    if kind == "image":
                        image_data_uri = bool(idx == 0)
                    break
            results[kind] = last
            if last.get("ok"):
                caps.append(kind)

        out = {"ok": True, "model": model, "cid": cid,
               "capabilities": caps, "results": results,
               "image_data_uri": image_data_uri,
               "baseline_tokens": baseline,
               "detail": "已按极小请求实测（含 token 用量核验）",
               "checked_at": time.time(), "cached": False}
        with self._lock:
            self._cache[key] = out
        return out


CAPABILITY_PROBE = CapabilityProbe()
