import os
import asyncio

import stripe
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from auth import get_current_client, invalidate_client_auth_cache
from chat_memory import delete_cache_values
from database import activate_paid_plan, get_client_billing_snapshot, update_subscription_status
from env_loader import load_backend_env
from security import rate_limit_request

load_backend_env()

stripe.api_key = os.getenv("STRIPE_SECRET_KEY")

router = APIRouter()
CACHE_KEYS_TEMPLATE = [
    "client:{client_id}:me",
    "client:{client_id}:dashboard-overview",
]


class CheckoutPayload(BaseModel):
    success_url: str | None = None
    cancel_url: str | None = None
    plan_code: str | None = None


PLAN_CONFIG = {
    "monthly": {"amount": 50000, "interval": "month", "months": 1, "label": "AI Agent Monthly Plan"},
    "yearly": {"amount": 399900, "interval": "year", "months": 12, "label": "AI Agent Yearly Plan"},
}


@router.post("/checkout/session", dependencies=[Depends(rate_limit_request)])
async def create_checkout_session(payload: CheckoutPayload, request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    if not stripe.api_key:
        raise HTTPException(status_code=500, detail="Stripe is not configured.")
    billing = await get_client_billing_snapshot(current_client["client_id"])
    if billing.get("access_blocked") and billing.get("billing_status") == "blocked":
        raise HTTPException(status_code=403, detail="This workspace is blocked. Contact the super admin.")

    origin = request.headers.get("origin") or request.headers.get("referer") or "http://localhost:3000"
    base_origin = origin.rstrip("/")
    success_url = payload.success_url or f"{base_origin}/dashboard/billing?status=success"
    cancel_url = payload.cancel_url or f"{base_origin}/dashboard/billing?status=cancelled"
    safe_plan_code = (payload.plan_code or "monthly").strip().lower()
    plan = PLAN_CONFIG.get(safe_plan_code)
    if not plan:
        raise HTTPException(status_code=400, detail="Unsupported plan selected.")

    session_kwargs = {
        "mode": "subscription",
        "success_url": success_url,
        "cancel_url": cancel_url,
        "client_reference_id": current_client["client_id"],
        "line_items": [
            {
                "price_data": {
                    "currency": "inr",
                    "product_data": {"name": plan["label"]},
                    "unit_amount": plan["amount"],
                    "recurring": {"interval": plan["interval"]},
                },
                "quantity": 1,
            }
        ],
        "subscription_data": {"metadata": {"client_id": current_client["client_id"], "plan_code": safe_plan_code}},
        "metadata": {"client_id": current_client["client_id"], "plan_code": safe_plan_code},
    }
    if current_client.get("email"):
        session_kwargs["customer_email"] = current_client["email"]

    session = await asyncio.to_thread(stripe.checkout.Session.create, **session_kwargs)
    return {"url": session.url, "id": session.id}


@router.post("/webhook/stripe")
async def stripe_webhook(request: Request) -> dict:
    payload = await request.body()
    signature = request.headers.get("stripe-signature", "")
    webhook_secret = os.getenv("STRIPE_WEBHOOK_SECRET")

    try:
        if webhook_secret:
            event = stripe.Webhook.construct_event(payload=payload, sig_header=signature, secret=webhook_secret)
        else:
            event = stripe.Event.construct_from(await request.json(), stripe.api_key)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail="Invalid Stripe webhook.") from exc

    event_type = event["type"]
    event_object = event["data"]["object"]
    client_id = (
        event_object.get("client_reference_id")
        or event_object.get("metadata", {}).get("client_id")
        or event_object.get("subscription_details", {}).get("metadata", {}).get("client_id")
    )
    plan_code = (
        event_object.get("metadata", {}).get("plan_code")
        or event_object.get("subscription_details", {}).get("metadata", {}).get("plan_code")
        or "monthly"
    )
    if client_id:
        cache_keys = [key.format(client_id=client_id) for key in CACHE_KEYS_TEMPLATE]
        if event_type in {"checkout.session.completed", "customer.subscription.created", "customer.subscription.updated"}:
            status_value = event_object.get("status") or "active"
            if status_value in {"active", "paid", "complete", "completed"}:
                months = 12 if plan_code == "yearly" else 1
                await activate_paid_plan(client_id, plan_code, months)
            updated_client = await update_subscription_status(client_id, status_value)
            await delete_cache_values(cache_keys)
            await invalidate_client_auth_cache(client_id, updated_client.get("phone_number") if updated_client else None)
        elif event_type in {"customer.subscription.deleted", "customer.subscription.paused"}:
            updated_client = await update_subscription_status(client_id, "canceled")
            await delete_cache_values(cache_keys)
            await invalidate_client_auth_cache(client_id, updated_client.get("phone_number") if updated_client else None)
    return {"received": True}
