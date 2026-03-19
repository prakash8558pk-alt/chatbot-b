import os
from pathlib import Path

import stripe
from dotenv import load_dotenv
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from auth import get_current_client
from database import update_subscription_status
from security import rate_limit_request

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

stripe.api_key = os.getenv("STRIPE_SECRET_KEY")

router = APIRouter()


class CheckoutPayload(BaseModel):
    success_url: str | None = None
    cancel_url: str | None = None


@router.post("/checkout/session", dependencies=[Depends(rate_limit_request)])
async def create_checkout_session(payload: CheckoutPayload, request: Request, current_client: dict = Depends(get_current_client)) -> dict:
    if not stripe.api_key:
        raise HTTPException(status_code=500, detail="Stripe is not configured.")

    origin = request.headers.get("origin") or request.headers.get("referer") or "http://localhost:3000"
    base_origin = origin.rstrip("/")
    success_url = payload.success_url or f"{base_origin}/dashboard/billing?status=success"
    cancel_url = payload.cancel_url or f"{base_origin}/dashboard/billing?status=cancelled"

    session_kwargs = {
        "mode": "subscription",
        "success_url": success_url,
        "cancel_url": cancel_url,
        "client_reference_id": current_client["client_id"],
        "line_items": [
            {
                "price_data": {
                    "currency": "inr",
                    "product_data": {"name": "AI Agent Enterprise SaaS"},
                    "unit_amount": 500000,
                    "recurring": {"interval": "month"},
                },
                "quantity": 1,
            }
        ],
        "subscription_data": {"metadata": {"client_id": current_client["client_id"]}},
        "metadata": {"client_id": current_client["client_id"]},
    }
    if current_client.get("email"):
        session_kwargs["customer_email"] = current_client["email"]

    session = stripe.checkout.Session.create(**session_kwargs)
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
    if client_id:
        if event_type in {"checkout.session.completed", "customer.subscription.created", "customer.subscription.updated"}:
            status_value = event_object.get("status") or "active"
            update_subscription_status(client_id, status_value)
        elif event_type in {"customer.subscription.deleted", "customer.subscription.paused"}:
            update_subscription_status(client_id, "canceled")
    return {"received": True}
