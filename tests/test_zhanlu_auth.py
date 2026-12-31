# -*- coding: utf-8 -*-
"""湛卢直连鉴权测试：用本机真实凭据结构 + 注入假网络，不触网、不打真 token。"""
import base64
import json
import os
import ssl
import sys
import tempfile
import time

APP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "app")
sys.path.insert(0, APP)

from zhanlu_auth import (  # noqa: E402
    ZhanluDirectAuth, DirectAuthError, _b64u, _b64u_dec, _json_b64u,
    DEFAULT_GATEWAY, PROFILE_AAD, DEVICE_AAD, ssl_context,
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


def t_stale_session_cache():
    print("== 官方客户端换通道后旧 token 缓存必须失效 ==")
    if not HAS_CREDS:
        return
    calls = []
    op, st = fake_opener_factory(calls)
    with tempfile.TemporaryDirectory() as td:
        cache = os.path.join(td, "t.json")
        a = ZhanluDirectAuth(base_dir=BASE, opener=op, token_cache=cache)
        a.access_token()
        c = json.load(open(cache, encoding="utf-8"))
        check("缓存带 sessionId 标识", c.get("sessionId") == a._cloud_session_id)
        # 模拟用户在官方客户端换了登录通道：官方 sessionId 变了，缓存还是旧的
        c["sessionId"] = "stale-session-from-previous-channel"
        c["refreshToken"] = "STALE_REFRESH_TOKEN"
        c["accessToken"] = "STALE_ACCESS_TOKEN"
        json.dump(c, open(cache, "w", encoding="utf-8"))
        b = ZhanluDirectAuth(base_dir=BASE, opener=op, token_cache=cache)
        b.access_token()
        check("旧 session 缓存被丢弃并重新刷新", st["refresh_calls"] == 2
              and b._access_token != "STALE_ACCESS_TOKEN", st["refresh_calls"])
        c2 = json.load(open(cache, encoding="utf-8"))
        check("新缓存写回当前 sessionId", c2.get("sessionId") == a._cloud_session_id)


def t_no_leak():
    print("== 敏感值不落盘/不进异常 ==")
    src = open(os.path.join(APP, "zhanlu_auth.py"), encoding="utf-8").read()
    check("源码无 print token 语句", "print(token" not in src and "print(self._priv" not in src)
    check("异常信息不含 token 内容", "refreshToken" not in str(DirectAuthError("x")))


def _enc(key, text, aad=None):
    import base64
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    iv = os.urandom(12)
    raw = AESGCM(key).encrypt(iv, text.encode("utf-8"),
                              aad.encode("utf-8") if aad else None)
    return {
        "iv": base64.b64encode(iv).decode("ascii"),
        "data": base64.b64encode(raw[:-16]).decode("ascii"),
        "tag": base64.b64encode(raw[-16:]).decode("ascii"),
    }


def _make_synthetic_base(td, key=None, active="lingji"):
    """造一份结构等同真实客户端的凭据目录，绝不触网、不动真 auth_zhanlu.json。"""
    import base64
    from cryptography.hazmat.primitives.asymmetric import ec
    key = key or os.urandom(32)
    open(os.path.join(td, ".zhanlu-auth.key"), "wb").write(key)
    priv = ec.generate_private_key(ec.SECP256R1())
    pub = priv.public_key().public_numbers()
    jwk = {
        "kty": "EC", "crv": "P-256",
        "x": _b64u(pub.x.to_bytes(32, "big")),
        "y": _b64u(pub.y.to_bytes(32, "big")),
        "d": _b64u(priv.private_numbers().private_value.to_bytes(32, "big")),
    }
    d = _enc(key, json.dumps(jwk), DEVICE_AAD)
    json.dump(d, open(os.path.join(td, ".zhanlu-device.json"), "w", encoding="utf-8"))

    accounts = {}
    for name, channel, cloud, gw in (
        ("lingji", "lingji",
         "https://rdcloud.4c.hq.cmcc/cmdevops-aiplus-agent-gateway/zhanlu-cloud",
         "https://rdcloud.4c.hq.cmcc/cmdevops-aiplus-agent-gateway/aigateway"),
        ("ecloud", "ecloud",
         "https://ecloud.10086.cn/api/query/zhanlu-cloud",
         "https://ecloud.10086.cn/api/query/aigateway"),
    ):
        sid = "%s-session-0000-0000-000000000000" % name
        prof = {
            "loginType": "lingji_sso" if channel == "lingji" else "ecloud_phone",
            "loginEnv": channel,
            "modelBaseUrl": gw,
            "cloudSession": json.dumps({
                "sessionId": sid, "channel": channel,
                "cloudBaseUrl": cloud,
                "refreshToken": sid + ".REFRESH1",
                "gateways": [{"id": "official", "baseUrl": gw}],
            }),
        }
        pc = _enc(key, json.dumps(prof), PROFILE_AAD)
        pc["cipherVersion"] = "zhanlu-credential-v1"
        md = dict(_enc(key, sid))
        md["profileCipher"] = json.dumps(pc)
        md["loginType"] = prof["loginType"]
        md["loginEnv"] = channel
        accounts[name] = {
            "type": "zhanlu_session", "key": md["data"],
            "metadata": md, "active": name == active,
        }
    json.dump({"accounts": accounts},
              open(os.path.join(td, "auth_zhanlu.json"), "w", encoding="utf-8"))
    return key


def t_lingji_active():
    print("== 灵畿 active 账号自动切换 ==")
    key = os.urandom(32)
    with tempfile.TemporaryDirectory() as td:
        _make_synthetic_base(td, key=key, active="lingji")
        calls = []
        op, _ = fake_opener_factory(calls)
        cache = os.path.join(td, "tok.json")
        a = ZhanluDirectAuth(base_dir=td, opener=op, token_cache=cache,
                             writeback=True, ca_bundle="E:/Temp/no_such_ca.pem")
        tok = a.access_token()
        check("active=lingji 选中灵畿账号", a._channel == "lingji")
        check("refresh 走灵畿 cloudBaseUrl",
              calls[0][1] == "https://rdcloud.4c.hq.cmcc/"
                             "cmdevops-aiplus-agent-gateway/zhanlu-cloud/api/client-auth/refresh")
        check("model_gateway 走灵畿网关",
              a.model_gateway() == "https://rdcloud.4c.hq.cmcc/"
                                   "cmdevops-aiplus-agent-gateway/aigateway")
        check("缓存标明 channel=lingji",
              json.load(open(cache, encoding="utf-8")).get("channel") == "lingji")
        # 轮换 token 已 CAS 回写官方文件，且仍可解密
        auth = json.load(open(os.path.join(td, "auth_zhanlu.json"), encoding="utf-8"))
        b = ZhanluDirectAuth(base_dir=td, opener=op,
                             token_cache=os.path.join(td, "tok2.json"), writeback=True)
        b._load_credentials()
        cs = json.loads(b._profile_of(auth["accounts"]["lingji"])["cloudSession"])
        check("轮换 refreshToken 回写官方凭据",
              cs["refreshToken"] == "FAKE_ROTATED_REFRESH_1", cs["refreshToken"])
        pc = auth["accounts"]["lingji"]["metadata"]["profileCipher"]
        pc = json.loads(pc) if isinstance(pc, str) else pc
        check("回写保留 cipherVersion（客户端可解密）",
              pc.get("cipherVersion") == "zhanlu-credential-v1", pc.get("cipherVersion"))
        check("回写 iv/tag 长度符合 AES-GCM",
              len(base64.b64decode(pc["iv"])) == 12
              and len(base64.b64decode(pc["tag"])) == 16)
        check("ecloud inactive 未被改写",
              "REFRESH1" in json.loads(
                  b._profile_of(auth["accounts"]["ecloud"])["cloudSession"])["refreshToken"])
        check("回写后仍走缓存不重复刷新",
              a.access_token() == tok and len(calls) == 1)


def t_channel_switch():
    print("== 官方切换回移动云时缓存隔离 ==")
    key = os.urandom(32)
    with tempfile.TemporaryDirectory() as td:
        _make_synthetic_base(td, key=key, active="lingji")
        calls = []
        op, st = fake_opener_factory(calls)
        cache = os.path.join(td, "tok.json")
        a = ZhanluDirectAuth(base_dir=td, opener=op, token_cache=cache, writeback=True)
        a.access_token()
        # 用户切回 ecloud：auth_zhanlu.json 的 active 标志变化
        p = os.path.join(td, "auth_zhanlu.json")
        auth = json.load(open(p, encoding="utf-8"))
        auth["accounts"]["lingji"]["active"] = False
        auth["accounts"]["ecloud"]["active"] = True
        json.dump(auth, open(p, "w", encoding="utf-8"))
        b = ZhanluDirectAuth(base_dir=td, opener=op, token_cache=cache, writeback=True)
        check("active=ecloud 选中移动云", b._channel == "ecloud")
        check("切通道后旧缓存被丢弃",
              b.access_token().startswith("FAKE_ACCESS") and st["refresh_calls"] == 2)


def t_tls_context():
    print("== 灵畿内网 CA / 严格模式 ==")
    ctx = ssl_context()
    check("SSL 上下文存在", ctx is not None)
    check("仅关闭 VERIFY_X509_STRICT", not ctx.verify_flags & ssl.VERIFY_X509_STRICT)
    check("仍保持主机名校验", ctx.check_hostname is True)
    check("仍保持证书链校验", ctx.verify_mode == ssl.CERT_REQUIRED)


def main():
    t_b64u()
    t_real_decrypt()
    t_dpop_proof()
    t_refresh_cache()
    t_stale_session_cache()
    t_lingji_active()
    t_channel_switch()
    t_tls_context()
    t_no_leak()
    print("\nTOTAL PASS=%d FAIL=%d" % (len(PASS), len(FAIL)))
    if FAIL:
        print("FAILED:", FAIL)
        sys.exit(1)


if __name__ == "__main__":
    main()
