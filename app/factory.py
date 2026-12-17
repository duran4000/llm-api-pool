"""
适配器工厂：按 config.json 的 channels 列表构建通道实例。
"""
import logging

from base import Adapter
from adapters.official import OfficialAdapter
from adapters.mobilework import MobileWorkAdapter
from adapters.zhanlu_kilo import ZhanluKiloAdapter
from adapters.zhanlu import ZhanluAdapter
from adapters.web import WebAdapter

log = logging.getLogger("pool.factory")

_ADAPTER_KINDS = {
    "web": WebAdapter,
    "official": OfficialAdapter,
    "mobilework": MobileWorkAdapter,
    "zhanlu_kilo": ZhanluKiloAdapter,
    "zhanlu": ZhanluAdapter,
    # "openai": OpenAiCompatAdapter,  # 预留：任意 OpenAI 兼容端点
}


def build_adapters(config) -> list:
    """从 config["channels"] 构建 Adapter 列表。channels = 按优先级排序的列表。"""
    channels = config.get("channels") or []
    adapters = []
    for i, ch in enumerate(channels):
        kind = (ch.get("kind") or "").strip().lower()
        cls = _ADAPTER_KINDS.get(kind)
        if cls is None:
            log.warning("跳过未知通道类型 %r（位置 %d）", kind, i)
            continue
        cid = ch.get("id") or ("%s-%d" % (kind, i + 1))
        try:
            a = cls.from_config(cid, ch)
            # from_config 各子类参数不一，统一在工厂这里落到基类 enabled。
            # 否则配置页勾选「停用」对 official / mobilework 根本不生效，
            # 其下模型仍会出现在 /v1/models 并被路由命中。
            a.enabled = bool(ch.get("enabled", True))
            adapters.append(a)
            log.info("通道已构建：%s (%s, priority=%s)", a.name, a.kind, a.priority)
        except Exception as e:
            log.warning("通道构建失败 %s：%r", cid, e)
    if not adapters:
        log.warning("!! 没有任何可用通道，全部请求将失败。请检查 config.json 的 channels 段。")
    return adapters
