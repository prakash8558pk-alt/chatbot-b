import math
from typing import Any

from database import (
    get_ai_usage_summary_today,
    get_runtime_settings_snapshot,
    log_ai_usage_event,
    sync_client_billing_state,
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

    billing = await sync_client_billing_state(client_id)
    if bool(billing.get("access_blocked")) or bool(billing.get("payment_required")):
        plan_code = sanitize_text(billing.get("plan_code"), max_length=40) or "trial"
        billing_status = sanitize_text(billing.get("billing_status"), max_length=40) or "payment_due"
        raise AiDailyTokenLimitReachedError(
            f"AI access is blocked for the {plan_code.upper()} workspace because billing is {billing_status.replace('_', ' ')}. Please upgrade or renew to continue."
        )
    org_limit = int((billing.get("custom_limits") or {}).get("daily_ai_token_limit") or settings.get("GLOBAL_DAILY_AI_TOKEN_LIMIT") or 0)
    user_limit = int((billing.get("custom_limits") or {}).get("daily_ai_user_token_limit") or settings.get("GLOBAL_DAILY_AI_USER_TOKEN_LIMIT") or 0)

    org_usage = await get_ai_usage_summary_today(client_id=client_id)
    if org_limit > 0 and int(org_usage.get("total_tokens") or 0) + max(0, estimated_tokens) > org_limit:
        raise AiDailyTokenLimitReachedError("Daily AI token limit reached for this workspace. Please try again tomorrow.")

    safe_actor_user_id = sanitize_text(actor_user_id, max_length=120) or ""
    user_usage = None
    if safe_actor_user_id and user_limit > 0:
        user_usage = await get_ai_usage_summary_today(client_id=client_id, actor_user_id=safe_actor_user_id)
        if int(user_usage.get("total_tokens") or 0) + max(0, estimated_tokens) > user_limit:
            raise AiDailyTokenLimitReachedError("Daily AI token limit reached for this user. Please try again tomorrow.")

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
