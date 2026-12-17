"""
LLM API 聚合池 —— 适配器基类与错误分类
======================================
统一「通道」抽象。每个通道 = 一个可用的 LLM API 来源：
  - 网页桥接（DeepSeek 账号池）
  - 官方 API（标准 OpenAI 格式）
  - MobileWork 本地代理
  - 任意第三方 OpenAI 兼容端点

熔断是**池级**逻辑（连续失败阈值/冷却/半开探测），适配器只负责：
  - 把 OpenAI 请求体对自己的上游做转换（模型名/路径/字段）
  - 发起请求，识别「该通道是否可用（应熔断）」的错误类型
  - 回吐统一格式的响应或流式迭代器

错误分类（pool 据此决定是否切换下一通道）：
  - UpstreamUnavailable：连接失败 / DNS / 超时 / 5xx / 401/403 —— 通道级故障，切下一通道
  - UpstreamRejected：4xx（除 401/403）—— 请求本身有问题，切下一通道无意义，直接回给客户端
  - RiskCooldown：账号被风控/配额受限 —— 记入熔断并冷却该通道，同时切下一通道
  - ModelError / SoftError：模型相关软失败 —— 不熔断，按通道内重试逻辑处理，最终可切下一通道
"""
import abc
import json
import time
from typing import Optional

UPSTREAM_UNAVAILABLE = "upstream_unavailable"
UPSTREAM_REJECTED = "upstream_rejected"
RISK_COOLDOWN = "risk_cooldown"
SOFT_ERROR = "soft_error"
OK = "ok"


def upstream_error_message(err, limit=300):
    """从上游错误体提取可读消息，兼容 OpenAI 嵌套结构与网关扁平结构。

    - 嵌套：``{"error": {"message": "..."}}`` 或 ``{"error": "..."}``；
    - 扁平：``{"errorMessage": "...", "errorCode": "M01C005"}``（直连/网关 5xx 实测）；
    - 兜底：截断的字符串表示。绝不把整个 dict 原样拼进用户提示。

    2026-12-18 端到端模拟发现非 zhanlu 的 official 兼容通道仍会把扁平 dict
    直接 str() 写进「所有可用通道均失败：{...}」，这里抽成公共实现供各适配器复用。
    """
    if isinstance(err, dict):
        nested = err.get("error")
        message = nested.get("message") if isinstance(nested, dict) else None
        if not message and isinstance(nested, str):
            message = nested
        if message:
            return str(message)
        flat = err.get("errorMessage") or err.get("message")
        if flat:
            code = err.get("errorCode")
            text = str(flat).strip()
            return ("上游错误 %s：%s" % (code, text)) if code else text
    return str(err)[:limit]


def upstream_error_text(raw, limit=300):
    """把上游原始响应文本解析成可读错误消息。

    JSON 错误体走 upstream_error_message（嵌套/扁平结构均可），其余按原文截断。
    2026-12-18：MobileWork / Zhanlu Kilo 之前把 detail 原始 JSON 直接拼进提示，
    上游若返回扁平 errorMessage 同样是不可读的字典文本。
    """
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", "replace")
    text = str(raw or "").strip()
    if not text:
        return ""
    try:
        parsed = json.loads(text)
    except Exception:
        return text[:limit]
    if isinstance(parsed, dict):
        return upstream_error_message(parsed, limit=limit)
    return text[:limit]


class UpstreamError(Exception):
    """统一的上游错误，携带分类，供池子做熔断/降级决策。"""

    def __init__(self, kind: str, message: str, status: Optional[int] = None,
                 payload: Optional[dict] = None, no_breaker: bool = False):
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.status = status
        self.payload = payload or {}
        # 瞬态故障（如上游超时）可切换到下一通道，但不计入熔断计数：
        # 一次偶发卡死不该让整条通道冷却，连累后续正常请求。
        self.no_breaker = bool(no_breaker)


class Adapter(abc.ABC):
    """通道适配器基类。"""

    # 子类必须覆盖
    kind = "base"

    def __init__(self, cid: str, name: str, priority: int,
                 timeout: float = 120.0, **extra):
        self.cid = cid                      # 通道唯一 id（用于熔断统计、亲和）
        self.name = name                    # 展示名
        self.priority = int(priority)       # 1 最高
        self.timeout = float(timeout)
        self.extra = extra
        self.enabled = True
        self._stats = {
            "ok": 0, "fail": 0, "last_error": "", "last_ts": 0.0, "total_latency": 0.0,
            "prompt_tokens": 0, "completion_tokens": 0,
        }
        self._lock = __import__("threading").Lock()

    # ---- 统计 ----

    def record(self, ok: bool, error: str = "", latency: float = 0.0,
               prompt_tokens: int = 0, completion_tokens: int = 0):
        with self._lock:
            self._stats["ok" if ok else "fail"] += 1
            if not ok:
                self._stats["last_error"] = error[:300]
            self._stats["last_ts"] = time.time()
            self._stats["total_latency"] += latency
            self._stats["prompt_tokens"] += int(prompt_tokens or 0)
            self._stats["completion_tokens"] += int(completion_tokens or 0)

    def reset_stats(self):
        """只清性能统计（成功率/延迟/错误），保留 token 累计。

        硬规矩：token 统计永不随「重置统计」清零——历史/本次 token 都要保留，
        只重置性能类指标。熔断、亲和、启停也不动。
        """
        with self._lock:
            self._stats["ok"] = 0
            self._stats["fail"] = 0
            self._stats["last_error"] = ""
            self._stats["last_ts"] = 0.0
            self._stats["total_latency"] = 0.0

    def stats(self) -> dict:
        with self._lock:
            s = dict(self._stats)
        total = s["ok"] + s["fail"]
        s["success_rate"] = round(s["ok"] / total * 100, 1) if total else None
        s["avg_latency"] = round(s["total_latency"] / total, 2) if total else 0
        return s

    # ---- 能力声明 ----

    def supports_model(self, model: str) -> bool:
        """该通道是否能服务某个逻辑模型名（默认：都是）。子类覆盖做精确路由。"""
        return True

    def list_models(self) -> list:
        """该通道可提供的模型描述（供 /v1/models 聚合）。"""
        return []

    # ---- 上游健康 ----

    def health(self) -> dict:
        """轻量健康检查，供管理页/预热。返回 {"ok": bool, "detail": str}。"""
        return {"ok": True, "detail": ""}

    # ---- 核心 ----

    @abc.abstractmethod
    def chat(self, body: dict, stream: bool):
        """执行一次对话。

        返回 (Response | StreamingResponse 迭代器), source_model, usage_dict。
        - stream=False：返回 (dict 响应体, model, usage)
        - stream=True ：返回 (迭代器, model, usage)
        失败时抛 UpstreamError。
        """
        raise NotImplementedError
