"""Token 累计账本（跨进程/热重载持久化）。

设计要点
--------
* adapter 的 `_stats` 是纯内存的「本次」统计，进程重启或管理页保存配置触发
  热重载（重建 pool）都会清零；本模块补一个落盘的「历史累计」，只记 token，
  不碰成功率/延迟等其他统计。
* 每次成功请求完成时累加一次 prompt/completion token，原子写盘。账本与 pool
  解耦（挂在 app.state，不在 build_channel_pool 里重建），所以热重载不清零。
* 估算 token（上游未给 usage）也计入，但单列 `estimated_*` 便于前端标注口径；
  失败请求 token 全为 0，不入账。
* `by_model` 按 (真实模型, 供应商 cid) 单列明细，供管理页看「谁在烧 token」。
  明细从本字段上线后开始累计；总量是完整历史，两者不要求相等，页面需标注口径。
* 写盘失败不影响请求（best-effort），坏文件按 0 起算，不阻塞启动。

运行形态：纯标准库，可独立测试。
"""
import json
import os
import threading
import time
from pathlib import Path


def _model_key(model, channel):
    """明细键用结构化二元组，模型名本身含 @ 时也不会串账。"""
    return json.dumps([str(model), str(channel)], ensure_ascii=False,
                      separators=(",", ":"))


class TokenLedger:
    """落盘的 token 累计计数器。"""

    def __init__(self, path=None):
        self.path = Path(path) if path else None
        self.lock = threading.RLock()
        self.data = {
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "estimated_prompt_tokens": 0,
            "estimated_completion_tokens": 0,
            "updated_at": 0.0,
            "by_model": {},
        }
        if self.path is not None:
            self._load()

    def _load(self):
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return
            for k in ("prompt_tokens", "completion_tokens",
                      "estimated_prompt_tokens", "estimated_completion_tokens"):
                v = raw.get(k, 0)
                self.data[k] = max(0, int(v or 0))
            v = raw.get("updated_at", 0.0)
            self.data["updated_at"] = float(v) if isinstance(v, (int, float)) else 0.0
            # 旧账本没有 by_model：明细从升级后起算，总量照旧保留。
            by_model = raw.get("by_model")
            if isinstance(by_model, dict):
                for key, item in by_model.items():
                    if not (isinstance(key, str) and isinstance(item, dict)):
                        continue
                    model, channel = item.get("model"), item.get("channel")
                    if not isinstance(model, str) or not isinstance(channel, str):
                        continue
                    # 历史账本迁移：早期 zhanlu 通道把通道名当模型名前缀
                    # （"通道id-模型名"）。归一成裸名并合并，数值只累加不清零。
                    # 幂等，磁盘已是新名时不会再动。
                    legacy_prefix = channel + "-"
                    if channel == "zhanlu" and model.startswith(legacy_prefix):
                        model = model[len(legacy_prefix):]
                    row = {"model": model, "channel": channel}
                    for f in ("prompt_tokens", "completion_tokens",
                              "estimated_prompt_tokens", "estimated_completion_tokens"):
                        row[f] = max(0, int(item.get(f, 0) or 0))
                    for f in ("first_at", "last_at"):
                        v = item.get(f, 0.0)
                        row[f] = float(v) if isinstance(v, (int, float)) else 0.0
                    # 不信任磁盘上的旧键，按 model/channel 规范化，避免串账。
                    key = _model_key(model, channel)
                    dest = self.data["by_model"].get(key)
                    if dest is None:
                        self.data["by_model"][key] = row
                        continue
                    # 同键合并（旧前缀行 + 新名行可能同时存在）：只累加，不动总量。
                    for f in ("prompt_tokens", "completion_tokens",
                              "estimated_prompt_tokens", "estimated_completion_tokens"):
                        dest[f] += row[f]
                    firsts = [v for v in (dest.get("first_at", 0.0), row["first_at"]) if v]
                    dest["first_at"] = min(firsts) if firsts else 0.0
                    dest["last_at"] = max(dest.get("last_at", 0.0), row["last_at"])
        except Exception:  # noqa: BLE001 坏文件不该挡住启动
            pass

    def _persist(self):
        if self.path is None:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(json.dumps(self.data, ensure_ascii=False),
                           encoding="utf-8")
            os.replace(tmp, self.path)  # 原子替换，避免半截文件
        except Exception:  # noqa: BLE001 落盘失败不能影响请求
            pass

    def add(self, prompt_tokens=0, completion_tokens=0, estimated=False,
            model="", channel=""):
        """累加一次成功请求的 token；estimated 标记上游未给 usage。

        model/channel 同时给出时额外记一笔按模型+供应商的明细（虚拟模型传
        解析后的真实模型名），缺省时只记总量，兼容旧调用方。
        """
        p = max(0, int(prompt_tokens or 0))
        c = max(0, int(completion_tokens or 0))
        if p == 0 and c == 0:
            return
        now = time.time()
        with self.lock:
            self.data["prompt_tokens"] += p
            self.data["completion_tokens"] += c
            if estimated:
                self.data["estimated_prompt_tokens"] += p
                self.data["estimated_completion_tokens"] += c
            self.data["updated_at"] = now
            if model and channel:
                key = _model_key(model, channel)
                row = self.data["by_model"].get(key)
                if row is None:
                    row = {"model": str(model), "channel": str(channel),
                           "prompt_tokens": 0, "completion_tokens": 0,
                           "estimated_prompt_tokens": 0,
                           "estimated_completion_tokens": 0,
                           "first_at": now, "last_at": now}
                    self.data["by_model"][key] = row
                row["prompt_tokens"] += p
                row["completion_tokens"] += c
                if estimated:
                    row["estimated_prompt_tokens"] += p
                    row["estimated_completion_tokens"] += c
                row["last_at"] = now
            self._persist()

    def snapshot(self):
        with self.lock:
            d = dict(self.data)
            d["by_model"] = {k: dict(v) for k, v in self.data["by_model"].items()}
        d["total_tokens"] = d["prompt_tokens"] + d["completion_tokens"]
        for row in d["by_model"].values():
            row["total_tokens"] = row["prompt_tokens"] + row["completion_tokens"]
        return d

    def reset(self):
        """清账本（管理页「重置所有统计」会调用）。"""
        with self.lock:
            self.data = {
                "prompt_tokens": 0,
                "completion_tokens": 0,
                "estimated_prompt_tokens": 0,
                "estimated_completion_tokens": 0,
                "updated_at": 0.0,
                "by_model": {},
            }
            self._persist()
