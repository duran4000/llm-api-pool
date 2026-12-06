"""
llm-api-pool 共享基础设施
=========================
内存日志缓冲、会话亲和、SSE 工具、token 估算。与具体通道无关。
"""
import json
import logging
import os
import re
import threading
import time
from pathlib import Path

# ---------------------------------------------------------------- 日志缓冲


class LogBuffer(logging.Handler):
    """把日志留在内存环形缓冲，供管理页实时查看。"""

    def __init__(self, capacity=500):
        super().__init__()
        self.capacity = capacity
        self.records = []
        self.lock = threading.RLock()

    def emit(self, record):
        try:
            line = "%s [%s] %s" % (
                time.strftime("%H:%M:%S", time.localtime(record.created)),
                record.levelname, record.getMessage())
            with self.lock:
                self.records.append(line)
                if len(self.records) > self.capacity:
                    del self.records[:len(self.records) - self.capacity]
        except Exception:
            pass

    def snapshot(self, limit=200):
        with self.lock:
            return self.records[-limit:]

    def clear(self):
        with self.lock:
            self.records.clear()


def setup_logging():
    """配置 root logger，挂上内存缓冲。返回 (log, buffer)。"""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    buf = LogBuffer()
    logging.getLogger().addHandler(buf)
    return logging.getLogger("pool"), buf


# ---------------------------------------------------------------- token 估算


def estimate_tokens(text) -> int:
    """粗估 token：CJK 约 1 字/token，其余约 4 字符/token。用于上下文预算，不求精确。"""
    if not text:
        return 0
    cjk = sum(1 for ch in text if "\u4e00" <= ch <= "\u9fff" or
              "\u3400" <= ch <= "\u4dbf" or "\u3000" <= ch <= "\u303f" or
              "\uff00" <= ch <= "\uffef")
    return max(1, cjk + (len(text) - cjk) // 4)


# ---------------------------------------------------------------- 会话亲和


class SessionAffinity:
    """把「同一客户端 + 同一模型」的短重叠请求钉在同一通道上。

    工具调用多轮最容易出现弹跳：round1 走了 web，round2 因为瞬时抖动切到
    official，模型不同、历史拼接格式不同，行为会不一致。窗口期内命中即续期。
    亲和只影响「首选通道」，通道失败时仍按池子规则降级，不阻塞熔断。
    """

    def __init__(self, window=15.0):
        self.window = float(window)
        self.lock = threading.Lock()
        self._map = {}  # key -> (channel_id, last_ts)

    def pin(self, key, channel_id):
        with self.lock:
            self._map[key] = (channel_id, time.time())

    def get(self, key, window=None):
        """读取钉住值；window 可覆盖实例默认窗口（auto-router 用 10 分钟）。

        命中即续期。传入的窗口现读配置，改配置不需要重建实例。
        """
        ttl = self.window if window is None else float(window)
        with self.lock:
            hit = self._map.get(key)
            if hit and time.time() - hit[1] <= ttl:
                self._map[key] = (hit[0], time.time())  # 续期（元组不可变，重建）
                return hit[0]
            if hit:
                self._map.pop(key, None)
            return None

    def clear(self):
        with self.lock:
            self._map.clear()

    def snapshot(self):
        with self.lock:
            return list(self._map.items())


def affinity_key(client_ip, model) -> str:
    """会话亲和键：客户端地址 + 逻辑模型名。"""
    return "%s|%s" % (client_ip or "", model or "")


# ---------------------------------------------------------------- 模型引用
# 逻辑模型名支持 "model@cid" 后缀限定通道（解决多提供商同模型 id 的歧义）。
# 例如 deepseek-chat@official = 强制走 official 通道的 deepseek-chat。
MODEL_CID_SEP = "@"


def parse_model_ref(model):
    """解析模型引用，返回 (base_model, cid_hint)。

    - "deepseek-chat@official" -> ("deepseek-chat", "official")
    - "deepseek-chat"          -> ("deepseek-chat", None)
    - "@official" / ""         -> (原样, None)  —— 裸名部分为空时不作后缀处理
    - "a@b@c"                  -> ("a@b", "c")  —— 只切最后一个 @

    只做语法切分，不校验 cid 是否存在（由路由层结合池内实际通道判断）。
    """
    s = (model or "").strip()
    if MODEL_CID_SEP not in s:
        return s, None
    base, sep, cid = s.rpartition(MODEL_CID_SEP)
    if not sep or not base or not cid:
        return s, None
    return base, cid.strip()


# ---------------------------------------------------------------- SSE 工具


def sse_chunk(obj) -> str:
    return "data: %s\n\n" % json.dumps(obj, ensure_ascii=False)


def sse_done() -> str:
    return "data: [DONE]\n\n"


# ---------------------------------------------------------------- 最近请求缓冲


class RecentBuffer:
    """最近请求记录环形缓冲（供管理页「最近请求」表）。

    默认纯内存（测试/临时实例）；传入 path 时把记录镜像到磁盘，
    重启后自动续上——之前重启即丢是因为只有内存副本。
    """

    def __init__(self, capacity=200, path=None):
        self.capacity = capacity
        self.path = Path(path) if path else None
        self.records = []
        self.lock = threading.RLock()
        if self.path is not None:
            self._load()

    def _load(self):
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):  # 兼容 {"records": [...]} 形态
                raw = raw.get("records")
            if isinstance(raw, list):
                rows = [r for r in raw if isinstance(r, dict)]
                self.records = rows[-self.capacity:]
        except Exception:  # noqa: BLE001 坏文件不该挡住启动
            pass

    def _persist(self):
        if self.path is None:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(json.dumps(self.records, ensure_ascii=False),
                           encoding="utf-8")
            os.replace(tmp, self.path)  # 原子替换，避免半截文件
        except Exception:  # noqa: BLE001 落盘失败不能影响请求
            pass

    def add(self, **kwargs):
        rec = {"time": time.strftime("%H:%M:%S"), "ts": time.time()}
        rec.update(kwargs)
        with self.lock:
            self.records.append(rec)
            if len(self.records) > self.capacity:
                del self.records[:len(self.records) - self.capacity]
            self._persist()

    def snapshot(self, limit=50):
        with self.lock:
            return list(self.records[-limit:])

    def clear(self):
        with self.lock:
            self.records.clear()
            self._persist()
