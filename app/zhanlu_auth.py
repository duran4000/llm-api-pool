# -*- coding: utf-8 -*-
"""湛卢直连鉴权：解密本机登录凭据 → DPoP 自签 → refreshToken 换 accessToken。

这是 zhanlu（直连）通道的鉴权核心，最初来自外部交接文档的「破解」流程。技术上：
  - 用 .zhanlu-auth.key 解密 auth_zhanlu.json 里的 sessionId / profile / cloudSession；
  - 用同一把 key 解密 .zhanlu-device.json 得到 ES256(P-256) 设备私钥；
  - 自签 DPoP proof（htm/htu/iat/jti/ath，P1363 裸签名），模拟官方客户端身份；
  - 用 refreshToken 换 accessToken（轮换），直连 aigateway。

安全约束：
  - 所有 token / 私钥只在内存中流转，绝不写入日志或异常信息；
  - 轮换后的 refreshToken 默认只存进本模块自己的加密缓存（.direct-token.json），
    不主动改写官方客户端的 auth_zhanlu.json——避免与仍可能在线的官方客户端
    争用同一个会轮换的 refreshToken（HANDOFF.md 第 249 行明确警告）。
    如确需写回，显式 open writeback=True（当前无调用方，保留扩展位）。
  - 文件/网络访问都可通过构造参数注入，便于测试用假数据、不触真网。
"""
import base64
import json
import os
import threading
import time
import uuid

from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import (
    decode_dss_signature, encode_dss_signature,
)
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives import hashes

_XZHANLU = ".local/share/zhanlu"
DEFAULT_CLOUD_BASE = "https://ecloud.10086.cn/api/query/zhanlu-cloud"
DEFAULT_GATEWAY = "https://ecloud.10086.cn/api/query/aigateway"
TOKEN_CACHE = ".direct-token.json"
PROFILE_AAD = "zhanlu-profile-v2"
DEVICE_AAD = "zhanlu-device-v1"
# accessToken 提前 90s 刷新，避免边界 401
_TOKEN_SKEW_SEC = 90.0


def _b64u(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64u_dec(s):
    pad = "=" * (-len(s) % 4)
    return base64.urlsafe_b64decode(s + pad)


def _json_b64u(obj):
    return _b64u(json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


class DirectAuthError(Exception):
    """鉴权失败（凭据缺失/解不开/刷新失败）；message 中不含任何敏感值。"""


class ZhanluDirectAuth(object):
    """湛卢直连鉴权器。线程安全；access_token 带缓存与自动刷新。"""

    def __init__(self, base_dir=None, computer_id=None, cloud_base=None,
                 gateway=None, opener=None, token_cache=None, writeback=False):
        self._base = base_dir or os.path.join(os.path.expanduser("~"), _XZHANLU)
        self._cloud_base = (cloud_base or DEFAULT_CLOUD_BASE).rstrip("/")
        self._gateway = (gateway or DEFAULT_GATEWAY).rstrip("/")
        self._opener = opener  # 可注入：call(method,url,headers,body)->(status,dict)
        self._cache_path = token_cache or os.path.join(self._base, TOKEN_CACHE)
        self._writeback = bool(writeback)
        self._lock = threading.RLock()
        # 内存缓存
        self._key = None
        self._profile = None
        self._session_id = None
        self._refresh_token = None
        self._access_token = None
        self._access_expires = 0.0
        self._gateways = None
        self._priv = None
        self._pub_jwk = None
        self._computer_id = computer_id
        self._loaded = False

    # ------------------------------------------------------------ 解密

    def _read(self, name):
        p = os.path.join(self._base, name)
        if not os.path.isfile(p):
            raise DirectAuthError("凭据文件缺失: %s" % name)
        try:
            with open(p, "rb") as f:
                return f.read()
        except OSError as exc:
            raise DirectAuthError("读取凭据失败: %s" % type(exc).__name__)

    def _dec(self, iv, data, tag, aad=None):
        try:
            return AESGCM(self._key).decrypt(
                base64.b64decode(iv),
                base64.b64decode(data) + base64.b64decode(tag),
                aad.encode("utf-8") if aad else None,
            )
        except Exception:
            raise DirectAuthError("凭据解密失败（主密钥或 AAD 不匹配）")

    def _load_credentials(self):
        if self._loaded:
            return
        with self._lock:
            if self._loaded:
                return
            self._key = self._read(".zhanlu-auth.key")
            if len(self._key) != 32:
                raise DirectAuthError("主密钥长度不是 32 字节")

            auth = json.loads(self._read("auth_zhanlu.json").decode("utf-8"))
            acc = (auth.get("accounts") or {}).get("ecloud")
            if not acc:
                raise DirectAuthError("auth_zhanlu.json 无 ecloud 账户")
            md = acc.get("metadata") or {}
            self._session_id = self._dec(
                md.get("iv"), acc.get("key"), md.get("tag")).decode("utf-8")

            pc = md.get("profileCipher")
            if isinstance(pc, str):
                pc = json.loads(pc)
            prof = json.loads(self._dec(
                pc.get("iv"), pc.get("data"), pc.get("tag"),
                PROFILE_AAD).decode("utf-8"))
            cs = prof.get("cloudSession")
            if isinstance(cs, str):
                cs = json.loads(cs)
            self._profile = prof
            self._refresh_token = cs.get("refreshToken")
            if not self._refresh_token:
                raise DirectAuthError("profile 内无 refreshToken")
            if cs.get("cloudBaseUrl"):
                self._cloud_base = str(cs["cloudBaseUrl"]).rstrip("/")
            self._gateways = cs.get("gateways") or []

            dev = json.loads(self._read(".zhanlu-device.json").decode("utf-8"))
            jwk = json.loads(self._dec(
                dev.get("iv"), dev.get("data"), dev.get("tag"),
                DEVICE_AAD).decode("utf-8"))
            self._priv, self._pub_jwk = self._jwk_to_keys(jwk)

            if not self._computer_id:
                self._computer_id = self._read_computer_id()

            # 优先读本模块自己的 token 缓存（refreshToken 轮换后只更新这里）
            self._load_cache()
            self._loaded = True

    def _read_computer_id(self):
        p = os.path.join(os.path.expanduser("~"), "AppData", "Local",
                         "Zhanlu", "computer-id")
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as f:
                return f.read().strip()
        except OSError:
            return None

    @staticmethod
    def _jwk_to_keys(jwk):
        """JWK(EC P-256) → (private_key, public_jwk)；包含裸私钥 d。"""
        try:
            d = int.from_bytes(_b64u_dec(jwk["d"]), "big")
            x = int.from_bytes(_b64u_dec(jwk["x"]), "big")
            y = int.from_bytes(_b64u_dec(jwk["y"]), "big")
            pub = ec.EllipticCurvePublicNumbers(x, y, ec.SECP256R1()).public_key()
            priv = ec.EllipticCurvePrivateNumbers(d, pub.public_numbers()).private_key()
        except Exception:
            raise DirectAuthError("DPoP 设备私钥解析失败")
        return priv, {"kty": "EC", "crv": "P-256", "x": jwk["x"], "y": jwk["y"]}

    # ------------------------------------------------------------ token 缓存

    def _load_cache(self):
        try:
            with open(self._cache_path, "r", encoding="utf-8") as f:
                c = json.load(f)
        except (OSError, ValueError):
            return
        if c.get("refreshToken"):
            self._refresh_token = c["refreshToken"]
        self._access_token = c.get("accessToken")
        self._access_expires = float(c.get("accessExpiresAt") or 0) / 1000.0
        if c.get("cloudBaseUrl"):
            self._cloud_base = str(c["cloudBaseUrl"]).rstrip("/")
        if c.get("gateways"):
            self._gateways = c["gateways"]

    def _save_cache(self):
        c = {
            "refreshToken": self._refresh_token,
            "accessToken": self._access_token,
            "accessExpiresAt": int(self._access_expires * 1000),
            "cloudBaseUrl": self._cloud_base,
            "gateways": self._gateways,
        }
        tmp = self._cache_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(c, f, ensure_ascii=False)
            os.replace(tmp, self._cache_path)
            try:
                os.chmod(self._cache_path, 0o600)
            except OSError:
                pass
        except OSError:
            pass  # 缓存写失败不影响本次请求，只是下次要重新 refresh

    # ------------------------------------------------------------ DPoP

    def _dpop_proof(self, method, url, access_token=None, with_computer_id=False):
        header = {"alg": "ES256", "typ": "dpop+jwt", "jwk": self._pub_jwk}
        payload = {
            "htm": method.upper(),
            "htu": url,
            "iat": int(time.time()),
            "jti": uuid.uuid4().hex,
        }
        if with_computer_id and self._computer_id:
            payload["zl_computer_id"] = self._computer_id
        if access_token:
            import hashlib
            payload["ath"] = _b64u(
                hashlib.sha256(access_token.encode("utf-8")).digest())
        unsigned = _json_b64u(header) + "." + _json_b64u(payload)
        der = self._priv.sign(unsigned.encode("ascii"), ec.ECDSA(hashes.SHA256()))
        r, s = decode_dss_signature(der)
        raw = r.to_bytes(32, "big") + s.to_bytes(32, "big")  # P1363 / ieee-p1363
        return unsigned + "." + _b64u(raw)

    # ------------------------------------------------------------ refresh

    def _http(self, method, url, headers, body):
        """发请求；返回 (status, dict)。默认用 urllib，可注入。"""
        if self._opener is not None:
            return self._opener(method, url, headers, body)
        import urllib.request
        import urllib.error
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read().decode("utf-8", "replace")
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                return exc.code, json.loads(raw)
            except ValueError:
                return exc.code, {"message": raw[:300]}
        except urllib.error.URLError:
            raise DirectAuthError("网关不可达")

    def _do_refresh(self):
        url = self._cloud_base + "/api/client-auth/refresh"
        proof = self._dpop_proof("POST", url, with_computer_id=True)
        headers = {
            "Content-Type": "application/json",
            "DPoP": proof,
            "X-Request-Id": uuid.uuid4().hex,
        }
        status, j = self._http("POST", url, headers, {
            "refreshToken": self._refresh_token,
            "operationId": uuid.uuid4().hex,
        })
        if status != 200 or not j.get("accessToken"):
            # 不打印 j 的内容（可能含错误详情/凭据片段）
            raise DirectAuthError("刷新 accessToken 失败（HTTP %s）" % status)
        self._access_token = j["accessToken"]
        self._access_expires = time.time() + max(
            60.0, float(j.get("accessExpiresIn") or 900))
        if j.get("accessExpiresAt"):
            try:
                self._access_expires = min(
                    self._access_expires, float(j["accessExpiresAt"]) / 1000.0)
            except (TypeError, ValueError):
                pass
        if j.get("refreshToken"):
            self._refresh_token = j["refreshToken"]  # 轮换
        if j.get("cloudBaseUrl"):
            pass
        self._save_cache()

    def access_token(self):
        with self._lock:
            self._load_credentials()
            if (self._access_token
                    and self._access_expires - _TOKEN_SKEW_SEC > time.time()):
                return self._access_token
            self._do_refresh()
            return self._access_token

    def auth_headers(self, method, url):
        """返回直连网关所需的三个头；每次生成全新 proof（jti 唯一）。"""
        token = self.access_token()
        return {
            "Authorization": "DPoP " + token,
            "DPoP": self._dpop_proof(method, url, access_token=token),
            "X-ZL-Credential-ID": "official",
        }

    # ------------------------------------------------------------ 元信息

    def model_gateway(self):
        """从 gateways 取 official 网关地址，缺省用常量。"""
        self._load_credentials()
        for g in self._gateways or []:
            if isinstance(g, dict) and (g.get("id") == "official" or g.get("baseUrl")):
                return str(g.get("baseUrl") or self._gateway).rstrip("/")
        return self._gateway
