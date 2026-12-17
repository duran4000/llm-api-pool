# -*- coding: utf-8 -*-
"""只读探测湛卢直连凭据文件结构（auth_zhanlu.json / .zhanlu-auth.key / .zhanlu-device.json）。
仅输出字段名/URL/长度等脱敏信息，绝不打印 token 或私钥明文。"""
import json
import os
import base64

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

BASE = os.path.join(os.environ["USERPROFILE"], ".local", "share", "zhanlu")


def dec(key, obj, aad=None):
    return AESGCM(key).decrypt(
        base64.b64decode(obj["iv"]),
        base64.b64decode(obj["data"]) + base64.b64decode(obj["tag"]),
        aad.encode() if aad else None,
    )


def main():
    key = open(os.path.join(BASE, ".zhanlu-auth.key"), "rb").read()
    auth = json.load(open(os.path.join(BASE, "auth_zhanlu.json"), encoding="utf-8"))
    acc = auth["accounts"]["ecloud"]
    md = acc["metadata"]

    # sessionId：iv/tag 在 metadata，密文在 accounts.ecloud.key
    sid = dec(key, {"iv": md["iv"], "tag": md["tag"], "data": acc["key"]}).decode()
    print("sessionId 解出: %d 字符" % len(sid))

    pc = md["profileCipher"]
    if isinstance(pc, str):
        pc = json.loads(pc)
    prof = json.loads(dec(key, pc, "zhanlu-profile-v2").decode())
    print("profile 字段:", list(prof.keys()))
    cs = prof.get("cloudSession")
    if isinstance(cs, str):
        cs = json.loads(cs)
    print("cloudSession 字段:", list(cs.keys()))
    print("cloudBaseUrl:", cs.get("cloudBaseUrl"))
    print("refreshExpiresAt:", cs.get("refreshExpiresAt"))
    print("gateways:", [(g.get("id"), g.get("baseUrl")) for g in (cs.get("gateways") or [])])
    print("refreshToken 长度:", len(cs.get("refreshToken") or ""))

    dev = json.load(open(os.path.join(BASE, ".zhanlu-device.json"), encoding="utf-8"))
    print("device 字段:", list(dev.keys()))
    jwk = json.loads(dec(key, dev, "zhanlu-device-v1").decode())
    print("device JWK:", {"kty": jwk.get("kty"), "crv": jwk.get("crv"),
                          "has_d": bool(jwk.get("d")), "x_len": len(jwk.get("x") or "")})


if __name__ == "__main__":
    main()
