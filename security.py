import html
import json
import ipaddress
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse
from pathlib import Path
from typing import Any

from fastapi import HTTPException, Request, WebSocket, status

from chat_memory import redis
from redis_state import decrement_counter, increment_counter

logger = logging.getLogger(__name__)

DEFAULT_RATE_LIMIT = 100
GLOBAL_API_RATE_LIMIT = int(os.getenv("GLOBAL_API_RATE_LIMIT", "60"))
AUTH_RATE_LIMIT = 40
AUTH_ME_RATE_LIMIT = 120
DASHBOARD_OVERVIEW_RATE_LIMIT = 30
ADMIN_LOGIN_RATE_LIMIT = 10
ADMIN_ME_RATE_LIMIT = 120
CLIENT_SETTINGS_WRITE_RATE_LIMIT = 20
CLIENT_ACCOUNT_SETTINGS_RATE_LIMIT = 10
CLIENT_INTEGRATIONS_RATE_LIMIT = 10
CLIENT_WIDGET_SETTINGS_RATE_LIMIT = 20
CLIENT_BUSINESS_PROFILE_RATE_LIMIT = 10
CLIENT_KNOWLEDGE_UPLOAD_RATE_LIMIT = 8
CLIENT_KNOWLEDGE_SCRAPE_RATE_LIMIT = 4
CLIENT_WHATSAPP_STATUS_RATE_LIMIT = 20
CLIENT_WHATSAPP_INIT_RATE_LIMIT = 6
CLIENT_WHATSAPP_ALERT_RATE_LIMIT = 12
CLIENT_WHATSAPP_CHATS_RATE_LIMIT = 90
CLIENT_WHATSAPP_MESSAGES_RATE_LIMIT = 120
CLIENT_WHATSAPP_SEND_RATE_LIMIT = 24
CLIENT_WHATSAPP_BOT_MODE_RATE_LIMIT = 30
INTERNAL_WHATSAPP_WEBHOOK_RATE_LIMIT = 240
INTERNAL_WHATSAPP_PREVIEW_RATE_LIMIT = 360
WIDGET_CONFIG_RATE_LIMIT = 100
WIDGET_HISTORY_RATE_LIMIT = 90
WIDGET_UPLOAD_RATE_LIMIT = 12
WIDGET_HEALTH_RATE_LIMIT = 120
ANALYTICS_PING_RATE_LIMIT = 360
WEBSOCKET_IP_RATE_LIMIT = 120
WEBSOCKET_SESSION_RATE_LIMIT = 10
WEBSOCKET_FINGERPRINT_RATE_LIMIT = 20
WEBSOCKET_CONNECT_RATE_LIMIT = 50
WEBSOCKET_MAX_MESSAGE_CHARS = 8000
WEBSOCKET_WIDGET_CONNECTION_LIMIT = 3
WEBSOCKET_ADMIN_CONNECTION_LIMIT = 10
WEBSOCKET_CONNECTION_TTL_SECONDS = 180
WINDOW_SECONDS = 60
TAG_BLOCKLIST = re.compile(r"(?is)<\s*(script|iframe|object|embed|style|link|meta)[^>]*>.*?<\s*/\s*\1\s*>")
TAG_STRIPPER = re.compile(r"(?is)<[^>]+>")
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
SQLI_BLOCKLIST = re.compile(r"(?is)\b(or\s+1\s*=\s*1|union\s+select)\b|--")
EVENT_HANDLER_BLOCKLIST = re.compile(r"(?is)<\s*img[^>]*onerror\s*=|onload\s*=|onclick\s*=")
SAFE_FILENAME_RE = re.compile(r"^[A-Za-z0-9._()\-\s]{1,120}$")
ALLOW_INSECURE_WEBHOOK_URLS = os.getenv("ALLOW_INSECURE_WEBHOOK_URLS", "false").strip().lower() in {"1", "true", "yes", "on"}
BLOCKED_OUTBOUND_HOSTS = {
    "localhost",
    "127.0.0.1",
    "0.0.0.0",
    "::1",
    "metadata.google.internal",
    "metadata",
    "169.254.169.254",
    "100.100.100.200",
    "host.docker.internal",
}
BLOCKED_OUTBOUND_SUFFIXES = (".localhost", ".local", ".internal")
PERSONA_GENERATION_DAILY_LIMIT = 2
PERSONA_GENERATION_HOURLY_LIMIT = 1
PERSONA_GENERATION_LIMIT_MESSAGE = "Daily limit reached or Please wait an hour. Upgrade to Pro for unlimited scans."
BUSINESS_PROFILE_IMAGE_UPLOAD_HOURLY_LIMIT = 5
BUSINESS_PROFILE_IMAGE_UPLOAD_LIMIT_MESSAGE = "Image upload limit reached. You can upload up to 5 images per hour."
SENSITIVE_KEY_VALUE_PATTERNS = [
    re.compile(r'(?i)("?(?:password|pass|pwd)"?\s*[:=]\s*)"[^"]*"'),
    re.compile(r"(?i)('?(?:password|pass|pwd)'?\s*[:=]\s*)'[^']*'"),
    re.compile(r"(?i)\b(?:password|pass|pwd)\s*=\s*[^\s,&]+"),
    re.compile(r'(?i)("?(?:api[_-]?key|secret|token|authorization|jwt|access[_-]?token|refresh[_-]?token|card_number|cvv|cvc)"?\s*[:=]\s*)"[^"]*"'),
    re.compile(r"(?i)('?(?:api[_-]?key|secret|token|authorization|jwt|access[_-]?token|refresh[_-]?token|card_number|cvv|cvc)'?\s*[:=]\s*)'[^']*'"),
    re.compile(r"(?i)\b(?:api[_-]?key|secret|token|authorization|jwt|access[_-]?token|refresh[_-]?token|card_number|cvv|cvc)\s*=\s*[^\s,&]+"),
]
EMAIL_SCRUBBER = re.compile(r"(?i)\b[A-Z0-9._%+\-]+@[A-Z0-9.\-]+\.[A-Z]{2,}\b")
BEARER_TOKEN_SCRUBBER = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._\-]+=*")
JWT_SCRUBBER = re.compile(r"\beyJ[A-Za-z0-9_\-=]+?\.[A-Za-z0-9_\-=]+(?:\.[A-Za-z0-9_\-=]+)?\b")
CARD_SCRUBBER = re.compile(r"\b(?:\d[ -]*?){13,19}\b")
API_KEY_SCRUBBER = re.compile(r"\b(?:sk|rk|pk|cf_test|cf_live|AIza)[A-Za-z0-9_\-]{8,}\b")
ADMIN_RATE_LIMIT_EXEMPT_PATH_PREFIXES = ("/api/admin",)
JSON_BODY_MAX_BYTES = int(os.getenv("JSON_BODY_MAX_BYTES", "262144"))
SENSITIVE_PAYLOAD_FIELDS = {"password", "m_pin", "current_password", "current_m_pin", "refresh_token"}
GOOGLE_OAUTH_QUERY_PARAM_ALLOWLIST = {"state", "code", "scope", "authuser", "prompt", "hd"}
PRODUCTION_ENVIRONMENT_NAMES = {"prod", "production"}
DEV_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}
ENVIRONMENT_NAME = (
    os.getenv("ENVIRONMENT")
    or os.getenv("APP_ENV")
    or os.getenv("NODE_ENV")
    or ""
).strip().lower()
IS_PRODUCTION_ENV = ENVIRONMENT_NAME in PRODUCTION_ENVIRONMENT_NAMES or os.getenv("RENDER") == "true"


def _is_admin_rate_limit_exempt_path(path: str | None) -> bool:
    normalized = str(path or "").strip().lower()
    return any(normalized == prefix or normalized.startswith(f"{prefix}/") for prefix in ADMIN_RATE_LIMIT_EXEMPT_PATH_PREFIXES)


def _is_trusted_local_host(value: str | None) -> bool:
    candidate = str(value or "").strip().lower()
    if not candidate:
        return False
    if candidate in DEV_LOCAL_HOSTS:
        return True
    if candidate.startswith("::ffff:"):
        candidate = candidate.split("::ffff:", 1)[1].strip()
        if candidate in DEV_LOCAL_HOSTS:
            return True
    if ":" in candidate and candidate.count(":") == 1:
        host_candidate, _, port_candidate = candidate.partition(":")
        if host_candidate and port_candidate.isdigit():
            candidate = host_candidate
            if candidate in DEV_LOCAL_HOSTS:
                return True
    try:
        parsed = ipaddress.ip_address(candidate)
    except ValueError:
        return False
    return parsed.is_loopback


def _should_skip_local_auth_rate_limit(path: str, client_host: str | None) -> bool:
    if IS_PRODUCTION_ENV:
        return False
    if not _is_trusted_local_host(client_host):
        return False
    return path.startswith("/api/auth/")


def _should_skip_local_live_chat_rate_limit(path: str, client_host: str | None) -> bool:
    if IS_PRODUCTION_ENV:
        return False
    if not _is_trusted_local_host(client_host):
        return False
    return path.startswith("/api/admin/live-chat/")


def _has_blocked_payload_pattern(value: str | None) -> bool:
    return contains_blocked_query_pattern(value) or contains_blocked_script_markup(value)


def _sanitize_payload_value(value: Any, *, max_length: int = 4000, field_name: str | None = None) -> Any:
    if isinstance(value, str):
        if field_name and field_name in SENSITIVE_PAYLOAD_FIELDS:
            if _has_blocked_payload_pattern(value):
                raise HTTPException(status_code=400, detail=f"Unsafe input detected in {field_name}.")
            return CONTROL_CHARS.sub(" ", value).strip()[:max_length]
        return ensure_safe_text_input(value, field_name="Payload", max_length=max_length)
    if isinstance(value, list):
        return [_sanitize_payload_value(item, max_length=max_length, field_name=field_name) for item in value]
    if isinstance(value, tuple):
        return tuple(_sanitize_payload_value(item, max_length=max_length, field_name=field_name) for item in value)
    if isinstance(value, dict):
        sanitized: dict[str, Any] = {}
        for key, item in value.items():
            safe_key = ensure_safe_text_input(str(key), field_name="Payload key", max_length=160) or ""
            sanitized[safe_key] = _sanitize_payload_value(item, max_length=max_length, field_name=safe_key)
        return sanitized
    return value


def sanitize_payload_tree(value: Any, *, max_length: int = 4000) -> Any:
    return _sanitize_payload_value(value, max_length=max_length)


def ensure_query_params_safe(request: Request) -> None:
    path = str(getattr(request.url, "path", "") or "").strip().lower()
    for key, raw_value in request.query_params.multi_items():
        if path.startswith("/api/auth/google/") and key.lower() in GOOGLE_OAUTH_QUERY_PARAM_ALLOWLIST:
            continue
        if _has_blocked_payload_pattern(raw_value):
            raise HTTPException(status_code=400, detail=f"Unsafe query parameter detected: {sanitize_text(key, max_length=80) or 'query'}")


def sanitize_json_body_bytes(raw_body: bytes, *, max_length: int = 4000) -> bytes:
    if not raw_body:
        return raw_body
    if len(raw_body) > JSON_BODY_MAX_BYTES:
        raise HTTPException(status_code=413, detail="Request body is too large.")
    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except UnicodeDecodeError as exc:
        raise HTTPException(status_code=400, detail="Request body encoding is invalid.") from exc
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail="Request body is invalid JSON.") from exc
    sanitized_payload = sanitize_payload_tree(payload, max_length=max_length)
    return json.dumps(sanitized_payload, ensure_ascii=True, separators=(",", ":")).encode("utf-8")


async def _check_rate_limit(identifier: str, limit: int) -> None:
    if redis is None:
        from database import increment_rate_limit_counter

        count = await increment_rate_limit_counter(identifier, window_seconds=WINDOW_SECONDS)
        if int(count) > limit:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"Rate limit exceeded. Maximum {limit} requests per minute.",
            )
        return
    key = f"ratelimit:{identifier}"
    try:
        count = await increment_counter(redis, key, ttl_seconds=WINDOW_SECONDS)
        if int(count) > limit:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"Rate limit exceeded. Maximum {limit} requests per minute.",
            )
    except HTTPException:
        raise
    except Exception:
        logger.exception("Redis rate limit check failed for %s; allowing request to continue.", identifier)


async def _get_window_rate_limit_count(identifier: str, *, window_seconds: int) -> int:
    if redis is None:
        from database import fetch_one

        row = await fetch_one("SELECT * FROM request_rate_limits WHERE scope_key = ?", (identifier,))
        if not row:
            return 0
        expires_at_raw = str(row.get("window_expires_at") or "").strip()
        try:
            expires_at = datetime.fromisoformat(expires_at_raw.replace("Z", "+00:00"))
        except ValueError:
            return 0
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if expires_at <= datetime.now(timezone.utc):
            return 0
        return int(row.get("hit_count") or 0)
    key = f"ratelimit:{identifier}:{window_seconds}"
    try:
        value = await redis.get(key)
    except Exception:
        logger.exception("Window rate-limit read failed for %s; falling back to database counter.", identifier)
        from database import fetch_one

        row = await fetch_one("SELECT * FROM request_rate_limits WHERE scope_key = ?", (identifier,))
        if not row:
            return 0
        expires_at_raw = str(row.get("window_expires_at") or "").strip()
        try:
            expires_at = datetime.fromisoformat(expires_at_raw.replace("Z", "+00:00"))
        except ValueError:
            return 0
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if expires_at <= datetime.now(timezone.utc):
            return 0
        return int(row.get("hit_count") or 0)
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


async def _consume_window_rate_limit(identifier: str, *, window_seconds: int) -> int:
    if redis is None:
        from database import increment_rate_limit_counter

        return int(await increment_rate_limit_counter(identifier, window_seconds=window_seconds))
    key = f"ratelimit:{identifier}:{window_seconds}"
    try:
        count = await increment_counter(redis, key, ttl_seconds=window_seconds)
        return int(count)
    except Exception:
        logger.exception("Window rate-limit increment failed for %s; falling back to database counter.", identifier)
        from database import increment_rate_limit_counter

        return int(await increment_rate_limit_counter(identifier, window_seconds=window_seconds))


async def rate_limit_persona_generation_request(request: Request) -> None:
    return None


async def rate_limit_business_profile_image_upload(request: Request, *, client_id: str, owner_user_id: str, count: int = 1) -> None:
    return None


async def rate_limit_request(request: Request) -> None:
    return None


def scrub_sensitive_data(value: object, *, max_length: int | None = 20000) -> str:
    if isinstance(value, str):
        text = value
    else:
        try:
            text = json.dumps(value, default=str, ensure_ascii=True)
        except Exception:  # noqa: BLE001
            text = str(value)
    text = CONTROL_CHARS.sub("", text)
    for pattern in SENSITIVE_KEY_VALUE_PATTERNS:
        text = pattern.sub(lambda match: f"{match.group(1)}[redacted]", text)
    text = EMAIL_SCRUBBER.sub("[redacted-email]", text)
    text = BEARER_TOKEN_SCRUBBER.sub("Bearer [redacted-token]", text)
    text = JWT_SCRUBBER.sub("[redacted-jwt]", text)
    text = API_KEY_SCRUBBER.sub("[redacted-secret]", text)
    text = CARD_SCRUBBER.sub("[redacted-card]", text)
    if max_length is not None and len(text) > max_length:
        text = f"{text[:max_length]}...[truncated]"
    return text


def anonymize_ip_address(value: str | None) -> str | None:
    candidate = sanitize_text(value, max_length=128) or ""
    if not candidate:
        return None
    try:
        address = ipaddress.ip_address(candidate)
    except ValueError:
        return None
    if address.version == 4:
        octets = candidate.split(".")
        if len(octets) == 4:
            return ".".join([octets[0], octets[1], octets[2], "0"])
        return None
    network = ipaddress.ip_network(f"{address}/64", strict=False)
    return str(network.network_address)


async def rate_limit_session(session_id: str, source: str | None = None) -> None:
    return None


async def rate_limit_websocket_message(websocket: WebSocket, session_id: str, *, fingerprint: str | None = None) -> bool:
    return True


async def rate_limit_websocket_connect(websocket: WebSocket, scope: str, *, fingerprint: str | None = None) -> bool:
    return True


async def reserve_websocket_slot(scope: str, identifier: str, limit: int) -> bool:
    return True


async def release_websocket_slot(scope: str, identifier: str) -> None:
    if redis is None:
        return
    key = f"ws-active:{scope}:{identifier}"
    try:
        next_count = await decrement_counter(redis, key, ttl_seconds=WEBSOCKET_CONNECTION_TTL_SECONDS)
    except Exception:  # noqa: BLE001
        return
    if int(next_count) <= 0:
        try:
            await redis.delete(key)
        except Exception:  # noqa: BLE001
            return


def ensure_websocket_message_size(raw_message: str, *, max_chars: int = WEBSOCKET_MAX_MESSAGE_CHARS) -> None:
    if len(raw_message or "") > max_chars:
        raise HTTPException(status_code=413, detail=f"Message too large. Maximum {max_chars} characters allowed.")


def ensure_safe_filename(value: str | None, *, field_name: str = "Filename", allowed_extensions: set[str] | None = None) -> str:
    candidate = (value or "").strip()
    if not candidate:
        raise HTTPException(status_code=400, detail=f"{field_name} is required.")
    if len(candidate) > 120:
        raise HTTPException(status_code=400, detail=f"{field_name} is too long.")
    if not SAFE_FILENAME_RE.match(candidate):
        raise HTTPException(status_code=400, detail=f"{field_name} contains invalid characters.")
    suffix = Path(candidate).suffix.lower()
    if allowed_extensions is not None and suffix not in allowed_extensions:
        raise HTTPException(status_code=400, detail=f"{field_name} extension is not allowed.")
    return candidate


def ensure_safe_outbound_webhook_url(value: str | None, *, field_name: str = "Webhook URL") -> str | None:
    candidate = (value or "").strip()
    if not candidate:
        return None
    if len(candidate) > 1000:
        raise HTTPException(status_code=400, detail=f"{field_name} is too long.")

    try:
        parsed = urlparse(candidate)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"{field_name} is invalid.") from exc

    scheme = (parsed.scheme or "").lower().strip()
    hostname = (parsed.hostname or "").lower().strip()
    if not scheme or not hostname or not parsed.netloc:
        raise HTTPException(status_code=400, detail=f"{field_name} must be a full URL.")
    if parsed.username or parsed.password:
        raise HTTPException(status_code=400, detail=f"{field_name} must not include embedded credentials.")
    if scheme not in {"https", "http"}:
        raise HTTPException(status_code=400, detail=f"{field_name} must use HTTPS.")
    if scheme == "http" and not ALLOW_INSECURE_WEBHOOK_URLS:
        raise HTTPException(status_code=400, detail=f"{field_name} must use HTTPS.")

    if hostname in BLOCKED_OUTBOUND_HOSTS or hostname.endswith(BLOCKED_OUTBOUND_SUFFIXES):
        raise HTTPException(status_code=400, detail=f"{field_name} cannot point to internal or local network hosts.")

    try:
        ip = ipaddress.ip_address(hostname)
    except ValueError:
        ip = None

    if ip is not None and (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved or ip.is_unspecified):
        raise HTTPException(status_code=400, detail=f"{field_name} cannot point to private or reserved IP addresses.")

    if parsed.fragment:
        raise HTTPException(status_code=400, detail=f"{field_name} must not contain URL fragments.")

    return candidate


def sanitize_text(value: str | None, *, max_length: int = 4000) -> str:
    if value is None:
        return ""
    sanitized = TAG_BLOCKLIST.sub(" ", value)
    sanitized = TAG_STRIPPER.sub(" ", sanitized)
    sanitized = CONTROL_CHARS.sub(" ", sanitized)
    sanitized = re.sub(r"\s+", " ", sanitized).strip()
    sanitized = html.escape(sanitized, quote=False)
    return sanitized[:max_length]


def contains_blocked_query_pattern(value: str | None) -> bool:
    if value is None:
        return False
    return bool(SQLI_BLOCKLIST.search(value))


def contains_blocked_script_markup(value: str | None) -> bool:
    if value is None:
        return False
    return bool(TAG_BLOCKLIST.search(value) or EVENT_HANDLER_BLOCKLIST.search(value))


def ensure_safe_text_input(value: str | None, *, field_name: str = "Input", max_length: int = 4000) -> str:
    if value is None:
        return ""
    if contains_blocked_query_pattern(value) or contains_blocked_script_markup(value):
        raise HTTPException(status_code=400, detail="Invalid characters or scripts detected.")
    return sanitize_text(value, max_length=max_length)


def cleanse_untrusted_text(value: str | None, *, max_length: int = 24000) -> str:
    cleaned = sanitize_text(value, max_length=max_length)
    for _ in range(3):
        decoded = html.unescape(cleaned)
        if decoded == cleaned:
            break
        cleaned = decoded
    cleaned = SQLI_BLOCKLIST.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:max_length]
