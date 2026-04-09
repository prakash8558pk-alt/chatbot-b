import math
from typing import Any

from database import (
    get_ai_usage_summary_today,
    get_runtime_settings_snapshot,
    log_ai_usage_event,
    sync_admin_usage_state,
)
from security import sanitize_text

SYSTEM_MAINTENANCE_MESSAGE = "System Maintenance: AI services are temporarily paused. Please try again shortly."


class AiSystemMaintenanceError(RuntimeError):
    pass


class AiDailyTokenLimitReachedError(RuntimeError):
    pass


def estimate_text_tokens(value: Any) -> int:
    text = sanitize_text(value, max_length=120000) or ""
    if not text:
        return 0
    return max(1, math.ceil(len(text) / 4))


def estimate_request_tokens(messages: list[dict[str, Any]] | None = None, *, text: str | None = None) -> int:
    if text is not None:
        return estimate_text_tokens(text)
    total = 0
    for item in messages or []:
        if not isinstance(item, dict):
            continue
        total += estimate_text_tokens(item.get("content"))
    return total


async def ensure_ai_request_allowed(
    client_id: str,
    *,
    actor_user_id: str | None = None,
    estimated_tokens: int = 0,
) -> dict[str, Any]:
    settings = await get_runtime_settings_snapshot()
    if bool(settings.get("GLOBAL_AI_STOP")):
        raise AiSystemMaintenanceError(SYSTEM_MAINTENANCE_MESSAGE)

    billing = await sync_admin_usage_state(client_id)
    org_limit = 0
    user_limit = 0

    org_usage = await get_ai_usage_summary_today(client_id=client_id)

    safe_actor_user_id = sanitize_text(actor_user_id, max_length=120) or ""
    user_usage = None
    if safe_actor_user_id:
        user_usage = await get_ai_usage_summary_today(client_id=client_id, actor_user_id=safe_actor_user_id)

    return {
        "settings": settings,
        "billing": billing,
        "org_usage": org_usage,
        "user_usage": user_usage,
        "org_limit": org_limit,
        "user_limit": user_limit,
    }


async def record_ai_usage(
    client_id: str,
    *,
    model_name: str,
    total_tokens: int,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    actor_user_id: str | None = None,
    provider: str = "openai",
) -> dict[str, Any] | None:
    return await log_ai_usage_event(
        client_id,
        provider=provider,
        model_name=model_name,
        total_tokens=max(0, int(total_tokens or 0)),
        prompt_tokens=max(0, int(prompt_tokens or 0)),
        completion_tokens=max(0, int(completion_tokens or 0)),
        actor_user_id=actor_user_id,
    )
