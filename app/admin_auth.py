"""管理页用户名密码认证（初始 admin/admin）。

会话用签名 cookie（HMAC-SHA256），不依赖服务端会话存储：
- 密码来自 config.admin_auth（缺省 admin/admin）
- 会话 token 里带用户名 + 过期时间 + 密码指纹，改密码后旧 token 立即失效
- cookie: HttpOnly + SameSite=Lax + Path=/，7 天有效

网段白名单也放这里统一管理，供 app.py 的中间件和 admin_routes 共用。
"""
import base64
import hashlib
import hmac
import ipaddress
import json
import time

COOKIE_NAME = "llm_pool_admin"
SESSION_DAYS = 7
DEFAULT_USERNAME = "admin"
DEFAULT_PASSWORD = "admin"
DEFAULT_NETWORKS = ["127.0.0.1/32", "::1/128", "100.64.0.0/28"]


def auth_config(cfg) -> dict:
    a = (cfg or {}).get("admin_auth") or {}
    return {
        "username": str(a.get("username") or DEFAULT_USERNAME),
        "password": str(a.get("password") or DEFAULT_PASSWORD),
    }


def list_networks(cfg) -> list:
    """允许访问的网段（CIDR）。空列表 = 不限制（不推荐）。"""
    raw = (cfg or {}).get("listen_networks")
    if raw is None:
        return list(DEFAULT_NETWORKS)
    if isinstance(raw, str):
        raw = [x.strip() for x in raw.replace(",", " ").split()]
    if not isinstance(raw, list):
        return list(DEFAULT_NETWORKS)
    out = []
    for s in raw:
        s = str(s).strip()
        if not s:
            continue
        try:
            out.append(str(ipaddress.ip_network(s, strict=False)))
        except ValueError:
            out.append(s)  # 保留非法值，describe() 里能看出来
    return out


def client_in_networks(client_ip: str, networks) -> bool:
    if not networks:
        return True
    try:
        ip = ipaddress.ip_address(str(client_ip or "").strip())
    except ValueError:
        return False
    for cidr in networks:
        try:
            if ip in ipaddress.ip_network(cidr, strict=False):
                return True
        except ValueError:
            continue
    return False


def _fingerprint(cfg) -> str:
    a = auth_config(cfg)
    return hashlib.sha256(("%s:%s" % (a["username"], a["password"])).encode()).hexdigest()[:16]


def verify_credentials(cfg, username: str, password: str) -> bool:
    a = auth_config(cfg)
    return (hmac.compare_digest(str(username or ""), a["username"])
            and hmac.compare_digest(str(password or ""), a["password"]))


def make_session(cfg) -> str:
    a = auth_config(cfg)
    exp = int(time.time()) + SESSION_DAYS * 86400
    payload = "%s|%d|%s" % (a["username"], exp, _fingerprint(cfg))
    sig = hmac.new(_fingerprint(cfg).encode(), payload.encode(), hashlib.sha256).hexdigest()[:32]
    raw = "%s|%s" % (payload, sig)
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def verify_session(cfg, token: str) -> bool:
    if not token:
        return False
    try:
        pad = "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(token + pad).decode()
        payload, sig = raw.rsplit("|", 1)
        user, exp, fp = payload.split("|", 2)
    except Exception:
        return False
    if fp != _fingerprint(cfg) or int(exp or 0) < time.time():
        return False
    expect = hmac.new(fp.encode(), payload.encode(), hashlib.sha256).hexdigest()[:32]
    return hmac.compare_digest(sig, expect)


def session_cookie(cfg, response, max_age=SESSION_DAYS * 86400):
    response.set_cookie(COOKIE_NAME, make_session(cfg), max_age=max_age,
                        httponly=True, samesite="lax", path="/")


def clear_cookie(response):
    response.delete_cookie(COOKIE_NAME, path="/")


def describe(cfg) -> dict:
    a = auth_config(cfg)
    return {
        "username": a["username"],
        "has_default_password": a["password"] == DEFAULT_PASSWORD,
        "networks": list_networks(cfg),
    }
