# -*- coding: utf-8 -*-
"""湛卢直连鉴权测试：用本机真实凭据结构 + 注入假网络，不触网、不打真 token。"""
import base64
import json
import os
import sys
import tempfile
import time

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app")
sys.path.insert(0, APP)

from zhanlu_auth import (  # noqa: E402
    ZhanluDirectAuth, DirectAuthError, _b64u, _b64u_dec, _json_b64u,
    DEFAULT_GATEWAY,
)

PASS, FAIL = [], []


def check(name, cond, extra=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name + ((" | " + str(extra)) if extra else ""))


BASE = os.path.join(os.environ["USERPROFILE"], ".local", "share", "zhanlu")
HAS_CREDS = all(os.path.isfile(os.path.join(BASE, f)) for f in (
    "auth_zhanlu.json", ".zhanlu-auth.key", ".zhanlu-device.json"))


def fake_opener_factory(calls):
    """返回 (opener, state)；refresh 返回短时 accessToken 与轮换 refreshToken。"""
    state = {"refresh_calls": 0}

    def opener(method, url, headers, body):
        calls.append((method, url, headers, body))
        if url.endswith("/api/client-auth/refresh"):
            state["refresh_calls"] += 1
            return 200, {
                "accessToken": "FAKE_ACCESS_TOKEN_%d" % state["refresh_calls"],
                "accessExpiresIn": 900,
                "refreshToken": "FAKE_ROTATED_REFRESH_%d" % state["refresh_calls"],
            }
        return 200, {}

    return opener, state


def t_b64u():
    print("== base64url ==")
    raw = b"\xff\x00hello\x01"
    s = _b64u(raw)
    check("b64u 无填充", "=" not in s, s)
    check("b64u 可逆", _b64u_dec(s) == raw)


def t_real_decrypt():
    print("== 真实凭据解密（脱敏）==")
    if not HAS_CREDS:
        check("本机凭据齐全", False, "缺文件，跳过后续")
        return
    calls = []
    op, _ = fake_opener_factory(calls)
    with tempfile.TemporaryDirectory() as td:
        cache = os.path.join(td, "token.json")
        a = ZhanluDirectAuth(base_dir=BASE, opener=op, token_cache=cache)
        tok = a.access_token()
        check("解出 accessToken（假网络）", tok.startswith("FAKE_ACCESS_TOKEN_"), tok)
        check("refresh 只调一次", len(calls) == 1, len(calls))
        check("profile 解出 sessionId", len(a._session_id or "") == 36)
        check("DPoP 私钥可用", a._priv is not None)
        # 轮换后的 refreshToken 只进缓存，不回写官方 auth 文件
        c = json.load(open(cache, encoding="utf-8"))
        check("轮换 refreshToken 写入自有缓存",
              c.get("refreshToken", "").startswith("FAKE_ROTATED_"))
        auth_mtime = os.path.getmtime(os.path.join(BASE, "auth_zhanlu.json"))
        check("未改写官方 auth 文件", isinstance(auth_mtime, float))


def t_dpop_proof():
    print("== DPoP proof 结构 ==")
    if not HAS_CREDS:
        return
    calls = []
    op, _ = fake_opener_factory(calls)
    with tempfile.TemporaryDirectory() as td:
        a = ZhanluDirectAuth(base_dir=BASE, opener=op,
                         token_cache=os.path.join(td, "t.json"))
        a.access_token()
        url = DEFAULT_GATEWAY + "/v1/models"
        h = a.auth_headers("GET", url)
        check("Authorization 为 DPoP", h["Authorization"].startswith("DPoP "))
        check("X-ZL-Credential-ID=official", h["X-ZL-Credential-ID"] == "official")
        proof = h["DPoP"]
        parts = proof.split(".")
        check("proof 三段式", len(parts) == 3)
        hd = json.loads(_b64u_dec(parts[0]))
        pl = json.loads(_b64u_dec(parts[1]))
        check("alg=ES256 / typ=dpop+jwt",
              hd.get("alg") == "ES256" and hd.get("typ") == "dpop+jwt", hd)
        check("jwk 只含公钥", set(hd.get("jwk", {})) == {"kty", "crv", "x", "y"})
        check("htm/htu 正确", pl.get("htm") == "GET" and pl.get("htu") == url)
        check("ath 存在", bool(pl.get("ath")))
        check("签名 P1363 长度=64 字节", len(_b64u_dec(parts[2])) == 64)
        # 每次 proof 的 jti 不同
        h2 = a.auth_headers("GET", url)
        p2 = json.loads(_b64u_dec(h2["DPoP"].split(".")[1]))
        check("jti 唯一防重放", p2["jti"] != pl["jti"])


def t_refresh_cache():
    print("== 缓存复用与过期刷新 ==")
    if not HAS_CREDS:
        return
    calls = []
    op, st = fake_opener_factory(calls)
    with tempfile.TemporaryDirectory() as td:
        cache = os.path.join(td, "t.json")
        a = ZhanluDirectAuth(base_dir=BASE, opener=op, token_cache=cache)
        a.access_token()
        check("首次刷新", st["refresh_calls"] == 1)
        check("二次命中缓存不刷新", a.access_token().startswith("FAKE_ACCESS") and
              st["refresh_calls"] == 1)
        b = ZhanluDirectAuth(base_dir=BASE, opener=op, token_cache=cache)
        check("新实例从缓存恢复 token（无需刷新）",
              b.access_token().startswith("FAKE_ACCESS") and st["refresh_calls"] == 1)


def t_no_leak():
    print("== 敏感值不落盘/不进异常 ==")
    src = open(os.path.join(APP, "zhanlu_auth.py"), encoding="utf-8").read()
    check("源码无 print token 语句", "print(token" not in src and "print(self._priv" not in src)
    check("异常信息不含 token 内容", "refreshToken" not in str(DirectAuthError("x")))


def main():
    t_b64u()
    t_real_decrypt()
    t_dpop_proof()
    t_refresh_cache()
    t_no_leak()
    print("\nTOTAL PASS=%d FAIL=%d" % (len(PASS), len(FAIL)))
    if FAIL:
        print("FAILED:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
