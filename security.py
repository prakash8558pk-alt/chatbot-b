import html
import re

from fastapi import HTTPException, Request, WebSocket, status

from chat_memory import redis

RATE_LIMIT = 20
WINDOW_SECONDS = 60
TAG_BLOCKLIST = re.compile(r"(?is)<\s*(script|iframe|object|embed|style|link|meta)[^>]*>.*?<\s*/\s*\1\s*>")
TAG_STRIPPER = re.compile(r"(?is)<[^>]+>")
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


async def _check_rate_limit(identifier: str) -> None:
    if redis is None:
        return
    key = f"ratelimit:{identifier}"
    count = await redis.incr(key)
    if int(count) == 1:
        await redis.expire(key, WINDOW_SECONDS)
    if int(count) > RATE_LIMIT:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"Rate limit exceeded. Maximum {RATE_LIMIT} requests per minute.",
        )


async def rate_limit_request(request: Request) -> None:
    client_host = request.client.host if request.client else "unknown"
    await _check_rate_limit(f"api-ip:{client_host}")


async def rate_limit_session(session_id: str, source: str | None = None) -> None:
    scope = source or "session"
    await _check_rate_limit(f"chat:{scope}:{session_id}")


async def rate_limit_websocket_message(websocket: WebSocket, session_id: str) -> bool:
    try:
        client_host = websocket.client.host if websocket.client else "unknown"
        await _check_rate_limit(f"ws-ip:{client_host}")
        await _check_rate_limit(f"ws-session:{session_id}")
        return True
    except HTTPException:
        await websocket.send_json(
            {
                "type": "system",
                "content": f"Rate limit reached. Please wait before sending more than {RATE_LIMIT} messages per minute.",
            }
        )
        return False


def sanitize_text(value: str | None, *, max_length: int = 4000) -> str:
    if value is None:
        return ""
    sanitized = TAG_BLOCKLIST.sub(" ", value)
    sanitized = TAG_STRIPPER.sub(" ", sanitized)
    sanitized = CONTROL_CHARS.sub(" ", sanitized)
    sanitized = re.sub(r"\s+", " ", sanitized).strip()
    sanitized = html.escape(sanitized, quote=False)
    return sanitized[:max_length]
