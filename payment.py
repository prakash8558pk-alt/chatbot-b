from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from auth import get_current_client, invalidate_client_auth_cache
from chat_memory import delete_cache_values
from security import rate_limit_request
from services.payment_gateway import CheckoutRequestData, get_payment_gateway_adapter

router = APIRouter()
CACHE_KEYS_TEMPLATE = [
    "client:{client_id}:me",
    "client:{client_id}:dashboard-overview",
]


class CheckoutPayload(BaseModel):
    success_url: str | None = None
    cancel_url: str | None = None
    plan_code: str | None = None
    duration_months: int | None = None


async def _invalidate_client_payment_cache(client_id: str | None) -> None:
    if not client_id:
        return
    cache_keys = [key.format(client_id=client_id) for key in CACHE_KEYS_TEMPLATE]
    await delete_cache_values(cache_keys)
    await invalidate_client_auth_cache(client_id, None)


@router.post("/checkout/session", dependencies=[Depends(rate_limit_request)])
async def create_checkout_session(
    payload: CheckoutPayload,
    request: Request,
    current_client: dict = Depends(get_current_client),
) -> dict:
    gateway = get_payment_gateway_adapter()
    return await gateway.create_checkout_session(
        payload=CheckoutRequestData(
            plan_code=str(payload.plan_code or "starter").strip().lower(),
            duration_months=max(1, int(payload.duration_months or 1)),
            success_url=payload.success_url,
            cancel_url=payload.cancel_url,
        ),
        request=request,
        current_client=current_client,
    )


async def _process_gateway_webhook(request: Request, *, forced_gateway: str | None = None) -> dict:
    gateway = get_payment_gateway_adapter(forced_gateway)
    result = await gateway.process_webhook(request=request)
    await _invalidate_client_payment_cache(result.get("client_id"))
    return result


@router.post("/webhook/payment")
async def payment_webhook(request: Request) -> dict:
    return await _process_gateway_webhook(request)


@router.post("/webhook/stripe")
async def stripe_webhook(request: Request) -> dict:
    return await _process_gateway_webhook(request, forced_gateway="stripe")


@router.post("/webhook/cashfree")
async def cashfree_webhook(request: Request) -> dict:
    return await _process_gateway_webhook(request, forced_gateway="cashfree")
