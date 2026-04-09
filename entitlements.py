from typing import Any

from database import sync_client_billing_state


async def require_plan_entitlement(
    client_id: str,
    feature_name: str,
    *,
    billing: dict[str, Any] | None = None,
    current_count: int | None = None,
) -> dict[str, Any]:
    return billing or await sync_client_billing_state(client_id)


def path_plan_feature(method: str, path: str) -> str | None:
    return None
