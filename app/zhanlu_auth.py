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
import ssl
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
PROFILE_CIPHER_VERSION = "zhanlu-credential-v1"
DEVICE_AAD = "zhanlu-device-v1"
# accessToken 提前 90s 刷新，避免边界 401
_TOKEN_SKEW_SEC = 90.0
# 灵畿内网 CA：Python 3.14 的 ssl.create_default_context 默认开 VERIFY_X509_STRICT，
# 会拒绝 CMCA Internal Root/Server CA 的 BasicConstraints 非 critical（Node 客户端能过）。
# 只清 STRICT，仍保留完整链校验与主机名校验。
_CA_FILENAME = "cmcc-internal-ca-bundle.pem"
_CA_FALLBACK = "X:/opengpt/Zhanlu/resources/app/zhanlu-agent/resources/cmcc-internal-ca-bundle.pem"
_SSL_CTX = None


def _find_ca_bundle(explicit=None):
    cands = []
    if explicit:
        cands.append(explicit)
    env = os.environ.get("ZHANLU_CA_BUNDLE")
    if env:
        cands.append(env)
    ext = os.environ.get("ZHANLU_EXTENSION_PATH")
    if ext:
        cands.append(os.path.join(ext, "resources", _CA_FILENAME))
    cands.append(_CA_FALLBACK)
    for p in cands:
        if p and os.path.isfile(p):
            return p
    return None


def ssl_context(ca_bundle=None):
    """直连网关 TLS 上下文：加载官方客户端内网 CA，仅关闭严格 BasicConstraints 校验。"""
    global _SSL_CTX
    if ca_bundle:
        ctx = ssl.create_default_context(cafile=ca_bundle)
        ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
        return ctx
    if _SSL_CTX is None:
        ca = _find_ca_bundle()
        ctx = ssl.create_default_context(cafile=ca) if ca else ssl.create_default_context()
        ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
        _SSL_CTX = ctx
    return _SSL_CTX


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
                 gateway=None, opener=None, token_cache=None, writeback=False,
                 ca_bundle=None):
        self._base = base_dir or os.path.join(os.path.expanduser("~"), _XZHANLU)
        self._cloud_base = (cloud_base or DEFAULT_CLOUD_BASE).rstrip("/")
        self._gateway = (gateway or DEFAULT_GATEWAY).rstrip("/")
        self._opener = opener  # 可注入：call(method,url,headers,body)->(status,dict)
        self._cache_path = token_cache or os.path.join(self._base, TOKEN_CACHE)
        self._writeback = bool(writeback)
        self._ca_bundle = ca_bundle or _find_ca_bundle()
        self._lock = threading.RLock()
        # 内存缓存
        self._key = None
        self._profile = None
        self._session_id = None
        self._cloud_session_id = None
        self._refresh_token = None
        self._access_token = None
        self._access_expires = 0.0
        self._gateways = None
        self._channel = "ecloud"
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

    @staticmethod
    def _channel_of(acc):
        md = acc.get("metadata") or {}
        lt = str(md.get("loginType") or "")
        le = str(md.get("loginEnv") or "")
        return "lingji" if (lt == "lingji_sso" or le == "lingji") else "ecloud"

    @staticmethod
    def _active_account(auth):
        """官方客户端当前 active 的账户；灵畿与移动云共用同一套 DPoP 协议，只是网关不同。"""
        accounts = (auth.get("accounts") or {})
        for acc in accounts.values():
            if isinstance(acc, dict) and acc.get("active") is True:
                return acc, ZhanluDirectAuth._channel_of(acc)
        for name in ("lingji", "ecloud"):
            acc = accounts.get(name)
            if isinstance(acc, dict):
                return acc, ZhanluDirectAuth._channel_of(acc)
        raise DirectAuthError("auth_zhanlu.json 无可用账户")

    def _profile_of(self, acc):
        md = acc.get("metadata") or {}
        pc = md.get("profileCipher")
        if isinstance(pc, str):
            pc = json.loads(pc)
        if not pc:
            raise DirectAuthError("profileCipher 缺失")
        return json.loads(self._dec(
            pc.get("iv"), pc.get("data"), pc.get("tag"),
            PROFILE_AAD).decode("utf-8"))

    def _load_credentials(self, force=False, use_cache=True):
        if self._loaded and not force:
            return
        with self._lock:
            if self._loaded and not force:
                return
            self._key = self._read(".zhanlu-auth.key")
            if len(self._key) != 32:
                raise DirectAuthError("主密钥长度不是 32 字节")

            auth = json.loads(self._read("auth_zhanlu.json").decode("utf-8"))
            acc, channel = self._active_account(auth)
            md = acc.get("metadata") or {}
            self._channel = channel
            self._session_id = self._dec(
                md.get("iv"), acc.get("key"), md.get("tag")).decode("utf-8")

            prof = self._profile_of(acc)
            cs = prof.get("cloudSession")
            if isinstance(cs, str):
                cs = json.loads(cs)
            self._profile = prof
            self._cloud_session_id = str(cs.get("sessionId") or "")
            self._refresh_token = cs.get("refreshToken")
            if not self._refresh_token:
                raise DirectAuthError("profile 内无 refreshToken")
            if cs.get("cloudBaseUrl"):
                self._cloud_base = str(cs["cloudBaseUrl"]).rstrip("/")
            elif prof.get("modelBaseUrl"):
                self._cloud_base = str(prof["modelBaseUrl"]).rstrip("/").replace(
                    "/aigateway", "/zhanlu-cloud")
            if cs.get("gateways"):
                self._gateways = cs["gateways"]
            elif prof.get("modelBaseUrl"):
                self._gateways = [{"id": "official", "baseUrl": prof["modelBaseUrl"]}]

            dev = json.loads(self._read(".zhanlu-device.json").decode("utf-8"))
            jwk = json.loads(self._dec(
                dev.get("iv"), dev.get("data"), dev.get("tag"),
                DEVICE_AAD).decode("utf-8"))
            self._priv, self._pub_jwk = self._jwk_to_keys(jwk)

            if not self._computer_id:
                self._computer_id = self._read_computer_id()

            # 优先读本模块自己的 token 缓存（refreshToken 轮换后只更新这里）
            if use_cache:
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
        # 官方客户端换登录通道/账号后 sessionId 会变；旧缓存里的 refreshToken 属于
        # 上一个 session，继续用会一直拿旧账号额度（「预算已超限」）并与客户端互踢。
        if self._cloud_session_id and c.get("sessionId") != self._cloud_session_id:
            return
        if c.get("channel") and c["channel"] != self._channel:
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
            "sessionId": self._cloud_session_id,
            "channel": self._channel,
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

    def http_context(self):
        """供适配器直连网关请求复用的 TLS 上下文。"""
        return ssl_context(self._ca_bundle)

    def _http(self, method, url, headers, body):
        """发请求；返回 (status, dict)。默认用 urllib，可注入。"""
        if self._opener is not None:
            return self._opener(method, url, headers, body)
        import urllib.request
        import urllib.error
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(
                    req, timeout=20, context=self.http_context()) as resp:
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

    def _writeback_refresh_token(self, used_refresh_token):
        """把轮换后的 refreshToken 写回官方 auth_zhanlu.json，避免与客户端互踢。

        服务端严格轮换 refreshToken：谁先刷新谁拿到下一枚，旧的一律 INVALID_REFRESH_TOKEN。
        中转与官方客户端共用同一 active 账号时，必须把新 token 同步回官方凭据文件；
        写前做 CAS 校验（sessionId 与刷新时用的旧 token 都未变），绝不覆盖客户端
        在并发期间写下的更新值。
        """
        if not self._writeback or not self._refresh_token:
            return
        try:
            path = os.path.join(self._base, "auth_zhanlu.json")
            auth = json.loads(self._read("auth_zhanlu.json").decode("utf-8"))
            acc, _ = self._active_account(auth)
            prof = self._profile_of(acc)
            cs = prof.get("cloudSession")
            cs = json.loads(cs) if isinstance(cs, str) else cs
            if not isinstance(cs, dict):
                return
            if str(cs.get("sessionId") or "") != self._cloud_session_id:
                return  # 客户端已换账号/重登，别回写旧会话
            if cs.get("refreshToken") != used_refresh_token:
                return  # 客户端已经抢先轮换，它的值更新
            cs["refreshToken"] = self._refresh_token
            prof["cloudSession"] = json.dumps(cs, ensure_ascii=False, separators=(",", ":"))
            iv = os.urandom(12)
            aes = AESGCM(self._key)
            enc = aes.encrypt(iv, json.dumps(
                prof, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
                PROFILE_AAD.encode("utf-8"))
            import base64 as _b64
            # 客户端 decryptProfile 强制要求 cipherVersion == zhanlu-credential-v1，
            # 缺这个字段会让官方客户端报「Unable to decrypt credential」且登不上。
            # 保留原 profileCipher 的所有字段，只更新密文三元组。
            old_pc = acc["metadata"].get("profileCipher")
            if isinstance(old_pc, str):
                old_pc = json.loads(old_pc)
            new_pc = dict(old_pc or {})
            new_pc.update({
                "iv": _b64.b64encode(iv).decode("ascii"),
                "data": _b64.b64encode(enc[:-16]).decode("ascii"),
                "tag": _b64.b64encode(enc[-16:]).decode("ascii"),
                "cipherVersion": PROFILE_CIPHER_VERSION,
            })
            acc["metadata"]["profileCipher"] = json.dumps(
                new_pc, separators=(",", ":"))
            tmp = path + ".direct-tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(auth, f, ensure_ascii=False, separators=(",", ":"))
            os.replace(tmp, path)
        except Exception:
            # 回写失败不影响本次请求（自有缓存已保存轮换 token）
            pass

    def _do_refresh(self, _retried=False):
        url = self._cloud_base + "/api/client-auth/refresh"
        proof = self._dpop_proof("POST", url, with_computer_id=True)
        headers = {
            "Content-Type": "application/json",
            "DPoP": proof,
            "X-Request-Id": uuid.uuid4().hex,
        }
        used = self._refresh_token
        status, j = self._http("POST", url, headers, {
            "refreshToken": used,
            "operationId": uuid.uuid4().hex,
        })
        if status == 401 and not _retried and self._channel == "lingji":
            # 官方客户端可能刚抢先轮换过 refreshToken；重读磁盘凭据再试一次。
            self._load_credentials(force=True, use_cache=False)
            return self._do_refresh(_retried=True)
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
        self._save_cache()
        if self._channel == "lingji":
            self._writeback_refresh_token(used)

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
