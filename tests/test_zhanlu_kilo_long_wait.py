"""
Zhanlu 长任务等待超时回归测试。

背景：POST /session/{id}/message 是长轮询，agent 执行期间上游不回字节。
以前复用通道级 timeout=600，导致中转在 600s 报超时，但 zl.exe 任务仍在跑
（实测 part 持续写到 1500s），成功记录与 token 全部丢失。
本测试固化：只有 message POST 使用 long_task_timeout，其他请求仍用普通 timeout。

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_long_wait.py
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "app" / "adapters"))

import zhanlu_kilo as zhanlu_mod  # noqa: E402
from zhanlu_kilo import DEFAULT_LONG_TASK_TIMEOUT, ZhanluKiloAdapter  # noqa: E402
from config_editor import _validate_channel  # noqa: E402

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


def make_adapter(**cfg):
    base = {
        "name": "Zhanlu long wait test",
        "zl_path": "/nonexistent/zl.exe",
        "timeout": 600,
    }
    base.update(cfg)
    return ZhanluKiloAdapter.from_config("zl", base)


def test_default_and_config():
    check("默认长等待足够长", DEFAULT_LONG_TASK_TIMEOUT >= 86400,
          str(DEFAULT_LONG_TASK_TIMEOUT))
    a = make_adapter()
    check("默认走 24h", a.long_task_timeout == DEFAULT_LONG_TASK_TIMEOUT,
          str(a.long_task_timeout))
    b = make_adapter(long_task_timeout=7200)
    check("配置可覆盖", b.long_task_timeout == 7200, str(b.long_task_timeout))
    check("普通 timeout 未被改", b.timeout == 600, str(b.timeout))


def test_config_editor_keeps_field():
    errors, warnings = [], []
    item = _validate_channel({
        "id": "zhanlu", "kind": "zhanlu_kilo", "timeout": 600,
        "long_task_timeout": 43200,
    }, errors, warnings)
    check("配置校验保留长等待", item.get("long_task_timeout") == 43200,
          str(item.get("long_task_timeout")))
    check("配置校验无错误", not errors, str(errors))

    errors2, warnings2 = [], []
    item2 = _validate_channel({
        "id": "zhanlu", "kind": "zhanlu_kilo",
    }, errors2, warnings2)
    check("缺省补 24h", item2.get("long_task_timeout") == 86400,
          str(item2.get("long_task_timeout")))
    check("缺省校验无错误", not errors2, str(errors2))


def test_request_timeout_passthrough():
    """_request 的 timeout 必须透传给 urlopen；未传时仍用通道级 timeout。"""
    a = make_adapter()
    captured = {}

    class FakeResp:
        def read(self):
            return b'{"ok": true}'

    def fake_urlopen(req, timeout=None):
        captured["timeout"] = timeout
        return FakeResp()

    orig = zhanlu_mod.urllib.request.urlopen
    zhanlu_mod.urllib.request.urlopen = fake_urlopen
    try:
        a._request("GET", "/config", auth="Basic x", base="http://127.0.0.1:1")
        check("默认用普通 timeout", captured.get("timeout") == 600,
              str(captured))
        a._request("GET", "/config", auth="Basic x", base="http://127.0.0.1:1",
                   timeout=86400)
        check("显式 timeout 透传", captured.get("timeout") == 86400,
              str(captured))
    finally:
        zhanlu_mod.urllib.request.urlopen = orig


def test_chat_post_uses_long_wait():
    """message POST 用长等待；随后 GET 历史仍走普通 timeout。"""
    a = make_adapter()
    a._ensure_server = lambda: ("http://127.0.0.1:1", "Basic x")
    a._new_session = lambda base, auth: {"id": "ses_long"}
    calls = []

    fake_result = {
        "info": {"tokens": {"input": 10, "output": 20}},
        "parts": [{"type": "text", "text": "完成"}],
    }

    def fake_request(method, path, payload=None, **kw):
        calls.append((method, path, kw))
        return fake_result

    a._request = fake_request
    a.chat({"model": "deepseek-v4.1-flash",
            "messages": [{"role": "user", "content": "跑个长任务"}]},
           stream=False)

    posts = [kw for m, p, kw in calls if m == "POST" and p.endswith("/message")]
    gets = [kw for m, p, kw in calls if m == "GET" and p.endswith("/message")]
    check("POST 存在", len(posts) == 1, str(calls))
    check("POST 用 long_task_timeout",
          posts and posts[0].get("timeout") == DEFAULT_LONG_TASK_TIMEOUT,
          str(posts))
    check("GET 存在", len(gets) == 1, str(calls))
    check("GET 不覆盖 timeout",
          gets and gets[0].get("timeout") is None, str(gets))


def main():
    print("=== zhanlu long wait tests ===")
    test_default_and_config()
    test_config_editor_keeps_field()
    test_request_timeout_passthrough()
    test_chat_post_uses_long_wait()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
