import asyncio
import base64
import hashlib
import hmac
import json
import os
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

import httpx
import stripe
from fastapi import HTTPException, Request

from database import (
    activate_paid_plan,
    execute,
    fetch_one,
    get_client_billing_snapshot,
    get_pricing_catalog,
    update_client_payment_gateway_state,
    update_subscription_status,
)


@dataclass(slots=True)
class CheckoutRequestData:
    plan_code: str
    duration_months: int = 1
    success_url: str | None = None
    cancel_url: str | None = None


class PaymentGatewayAdapter(ABC):
    gateway_name: str

    @abstractmethod
    async def create_checkout_session(self, *, payload: CheckoutRequestData, request: Request, current_client: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    @abstractmethod
    async def verify_payment_signature(self, *, request: Request, raw_body: bytes) -> dict[str, Any]:
        raise NotImplementedError

    @abstractmethod
    async def process_webhook(self, *, request: Request) -> dict[str, Any]:
        raise NotImplementedError


DEFAULT_PLAN_CONFIG: dict[str, dict[str, Any]] = {
    "starter": {"price_inr": 199, "months": 1, "label": "TrendingAI Starter Plan"},
    "basic": {"price_inr": 499, "months": 1, "label": "TrendingAI Basic Plan"},
    "pro": {"price_inr": 999, "months": 1, "label": "TrendingAI Pro Plan"},
    "scale": {"price_inr": 1999, "months": 1, "label": "TrendingAI Scale Plan"},
}
ALLOWED_DURATION_MONTHS = {1, 6, 12}


def _sanitize_duration_months(value: Any) -> int:
    try:
        parsed = int(value or 1)
    except (TypeError, ValueError):
        parsed = 1
    return parsed if parsed in ALLOWED_DURATION_MONTHS else 1


def _normalize_discount(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    return {
        "enabled": bool(value.get("enabled")),
        "type": "flat" if str(value.get("type") or "").strip().lower() == "flat" else "percent",
        "value": max(0, int(value.get("value") or 0)),
        "label": str(value.get("label") or "").strip(),
    }


def _resolve_discount(catalog: dict[str, Any], billing: dict[str, Any], duration_months: int) -> dict[str, Any]:
    assigned_discount = billing.get("assigned_discount") if isinstance(billing.get("assigned_discount"), dict) else {}
    if (
        bool(assigned_discount.get("enabled"))
        and max(1, int(assigned_discount.get("duration_months") or 1)) == duration_months
        and int(assigned_discount.get("value") or 0) > 0
    ):
        return _normalize_discount(assigned_discount)
    global_discounts = catalog.get("global_discounts") if isinstance(catalog.get("global_discounts"), dict) else {}
    return _normalize_discount(global_discounts.get(str(duration_months)))


def _apply_discount(amount: int, discount: dict[str, Any]) -> int:
    if not discount.get("enabled") or int(discount.get("value") or 0) <= 0:
        return amount
    if discount.get("type") == "flat":
        return max(0, amount - int(discount.get("value") or 0))
    return max(0, int(round(amount - (amount * int(discount.get("value") or 0) / 100))))


async def _get_plan_config(plan_code: str, *, duration_months: int = 1, billing: dict[str, Any] | None = None) -> dict[str, Any]:
    safe_plan_code = str(plan_code or "").strip().lower()
    safe_duration_months = _sanitize_duration_months(duration_months)
    fallback = DEFAULT_PLAN_CONFIG.get(safe_plan_code)
    catalog = await get_pricing_catalog()
    for plan in catalog.get("plans", []):
        code = str(plan.get("code") or "").strip().lower()
        if code == safe_plan_code:
            base_price = max(0, int(plan.get("price_inr") or (fallback or {}).get("price_inr") or 0))
            subtotal = base_price * safe_duration_months
            applied_discount = _resolve_discount(catalog, billing or {}, safe_duration_months)
            return {
                "price_inr": _apply_discount(subtotal, applied_discount),
                "base_price_inr": base_price,
                "list_price_inr": subtotal,
                "months": safe_duration_months,
                "label": str(plan.get("name") or (fallback or {}).get("label") or safe_plan_code.title()),
                "discount": applied_discount,
            }
    if fallback:
        base_price = max(0, int(fallback.get("price_inr") or 0))
        subtotal = base_price * safe_duration_months
        applied_discount = _resolve_discount(catalog, billing or {}, safe_duration_months)
        return {
            "price_inr": _apply_discount(subtotal, applied_discount),
            "base_price_inr": base_price,
            "list_price_inr": subtotal,
            "months": safe_duration_months,
            "label": str(fallback.get("label") or safe_plan_code.title()),
            "discount": applied_discount,
        }
    raise HTTPException(status_code=400, detail="Unsupported plan selected.")


def _resolve_public_app_url(request: Request) -> str:
    raw_origin = (
        request.headers.get("x-app-origin")
        or request.headers.get("origin")
        or request.headers.get("referer")
        or os.getenv("PAYMENT_PUBLIC_URL")
        or os.getenv("NEXT_PUBLIC_APP_URL")
        or os.getenv("APP_PUBLIC_URL")
        or os.getenv("FRONTEND_PUBLIC_URL")
        or ""
    )
    safe_origin = str(raw_origin or "").rstrip("/")
    if safe_origin and "://" in safe_origin:
        safe_origin = safe_origin.split("://", 1)[0] + "://" + safe_origin.split("://", 1)[1].split("/", 1)[0]
    if not safe_origin:
        raise HTTPException(status_code=500, detail="APP_PUBLIC_URL or FRONTEND_PUBLIC_URL is required for payment redirects.")
    if safe_origin.startswith("http://localhost") or safe_origin.startswith("http://127.0.0.1"):
        https_fallback = (
            str(os.getenv("PAYMENT_PUBLIC_URL") or "").rstrip("/")
            or str(os.getenv("NEXT_PUBLIC_APP_URL") or "").rstrip("/")
            or str(os.getenv("PRODUCTION_PUBLIC_URL") or "").rstrip("/")
        )
        if https_fallback.startswith("https://"):
            return https_fallback
    return safe_origin


def _sanitize_cashfree_plan(value: Any) -> str | None:
    candidate = str(value or "").strip().lower()
    return candidate if candidate in DEFAULT_PLAN_CONFIG else None


def _sanitize_payment_duration(value: Any) -> int:
    return _sanitize_duration_months(value)


def _extract_cashfree_nested(payload: Any, paths: list[str]) -> Any:
    for path in paths:
        current = payload
        ok = True
        for key in path.split("."):
            if not isinstance(current, dict) or key not in current:
                ok = False
                break
            current = current[key]
        if ok and current not in {None, ""}:
            return current
    return None


class CashfreeAdapter(PaymentGatewayAdapter):
    gateway_name = "cashfree"

    def __init__(self) -> None:
        self.app_id = str(os.getenv("CASHFREE_APP_ID") or "").replace("'", "").replace('"', "").strip()
        self.secret_key = str(os.getenv("CASHFREE_SECRET_KEY") or "").replace("'", "").replace('"', "").strip()
        configured_env = str(
            os.getenv("CASHFREE_ENV") or os.getenv("NEXT_PUBLIC_CASHFREE_ENV") or ""
        ).strip().lower()
        self.cashfree_env = "sandbox" if configured_env == "sandbox" else "production"
        default_base_url = "https://sandbox.cashfree.com" if self.cashfree_env == "sandbox" else "https://api.cashfree.com"
        self.api_base_url = str(os.getenv("CASHFREE_API_BASE_URL") or default_base_url).rstrip("/")

    async def create_checkout_session(self, *, payload: CheckoutRequestData, request: Request, current_client: dict[str, Any]) -> dict[str, Any]:
        if not self.app_id or not self.secret_key or not self.api_base_url:
            raise HTTPException(status_code=500, detail="Cashfree is not configured.")
        billing = await get_client_billing_snapshot(current_client["client_id"])
        if billing.get("access_blocked") and billing.get("billing_status") == "blocked":
            raise HTTPException(status_code=403, detail="This workspace is blocked. Contact the super admin.")

        plan = await _get_plan_config(payload.plan_code, duration_months=payload.duration_months, billing=billing)
        app_url = _resolve_public_app_url(request)
        order_id = f"trai_{payload.plan_code}_{plan['months']}m_{int(time.time() * 1000)}"
        customer_name = str(current_client.get("name") or current_client.get("business_name") or "Workspace User")[:80]
        customer_phone = "".join(char for char in str(current_client.get("phone_number") or current_client.get("phone") or "9999999999") if char.isdigit())[-10:] or "9999999999"

        async with httpx.AsyncClient(timeout=20) as client:
            response = await client.post(
                f"{self.api_base_url}/pg/orders",
                headers={
                    "x-client-id": self.app_id,
                    "x-client-secret": self.secret_key,
                    "x-api-version": "2023-08-01",
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
                json={
                    "order_id": order_id,
                    "order_amount": plan["price_inr"],
                    "order_currency": "INR",
                    "customer_details": {
                        "customer_id": current_client["client_id"],
                        "customer_phone": customer_phone,
                        "customer_name": customer_name,
                    },
                    "order_tags": {
                        "plan_code": str(payload.plan_code),
                        "duration_months": str(int(plan["months"])),
                    },
                    "order_meta": {
                        "return_url": payload.success_url or f"{app_url}/dashboard/billing?status=success&order_id={{order_id}}&duration={int(plan['months'])}",
                        "notify_url": f"{app_url}/api/webhooks/cashfree",
                    },
                },
            )
            raw_text = await response.aread()
        data = json.loads(raw_text.decode("utf-8")) if raw_text else {}
        if not response.is_success:
            raise HTTPException(
                status_code=response.status_code,
                detail=str(data.get("message") or data.get("detail") or "Cashfree order creation failed."),
            )
        return {
            "gateway": self.gateway_name,
            "paymentSessionId": str(data.get("payment_session_id") or ""),
            "orderId": str(data.get("order_id") or order_id),
            "planCode": payload.plan_code,
            "amount": plan["price_inr"],
            "durationMonths": int(plan["months"]),
            "cashfreeEnv": self.cashfree_env,
        }

    async def verify_payment_signature(self, *, request: Request, raw_body: bytes) -> dict[str, Any]:
        signature = request.headers.get("x-webhook-signature") or ""
        timestamp = request.headers.get("x-webhook-timestamp") or ""
        if not signature or not timestamp or not self.secret_key:
            raise HTTPException(status_code=401, detail="Invalid payment signature.")
        generated = base64.b64encode(
            hmac.new(self.secret_key.encode("utf-8"), raw_body + timestamp.encode("utf-8"), hashlib.sha256).digest()
        ).decode("ascii")
        incoming = signature.encode("utf-8")
        expected = generated.encode("utf-8")
        if len(incoming) != len(expected) or not hmac.compare_digest(incoming, expected):
            raise HTTPException(status_code=401, detail="Invalid payment signature.")
        try:
            return json.loads(raw_body.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail="Invalid payment payload.") from exc

    async def process_webhook(self, *, request: Request) -> dict[str, Any]:
        raw_body = await request.body()
        payload = await self.verify_payment_signature(request=request, raw_body=raw_body)
        event_type = str(payload.get("type") or "")
        payment_status = str(
            _extract_cashfree_nested(payload, ["data.payment.payment_status", "data.order.order_status"]) or ""
        ).upper()
        if "SUCCESS" not in event_type and "SUCCESS" not in payment_status and "PAID" not in payment_status:
            return {"received": True, "ignored": True, "gateway": self.gateway_name}

        client_id = str(
            _extract_cashfree_nested(payload, ["data.customer_details.customer_id", "data.order.customer_details.customer_id"]) or ""
        ).strip()
        cf_order_id = str(
            _extract_cashfree_nested(payload, ["data.order.cf_order_id", "data.payment.cf_order_id", "data.order.order_id"]) or ""
        ).strip()
        amount = int(round(float(_extract_cashfree_nested(payload, ["data.order.order_amount", "data.payment.payment_amount"]) or 0)))
        duration_months = _sanitize_payment_duration(
            _extract_cashfree_nested(payload, ["data.order.order_tags.duration_months", "data.payment.payment_tags.duration_months"])
        )
        plan_code = (
            _sanitize_cashfree_plan(
                _extract_cashfree_nested(payload, ["data.order.order_tags.plan_code", "data.payment.payment_group", "data.order.order_note"])
            )
            or _sanitize_cashfree_plan(cf_order_id.split("_")[1] if "_" in cf_order_id else "")
        )
        if not client_id or not cf_order_id or not plan_code:
            raise HTTPException(status_code=400, detail="Unsupported payment payload.")

        duplicate = await fetch_one("SELECT cf_order_id FROM cashfree_payments WHERE cf_order_id = ? LIMIT 1", (cf_order_id,))
        if duplicate:
            return {"received": True, "duplicate": True, "gateway": self.gateway_name, "client_id": client_id}

        plan = await _get_plan_config(plan_code, duration_months=duration_months)
        await activate_paid_plan(client_id, plan_code, int(plan.get("months") or 1))
        await update_subscription_status(client_id, "active")
        await update_client_payment_gateway_state(
            client_id,
            payment_gateway_used=self.gateway_name,
            gateway_customer_id=client_id,
            last_transaction_id=cf_order_id,
        )
        await execute(
            """
            INSERT INTO cashfree_payments (id, cf_order_id, client_id, plan_tier, order_amount, payment_source)
            VALUES (?, ?, ?, ?, ?, 'cashfree')
            """,
            (f"cf_{cf_order_id}", cf_order_id, client_id, plan_code, amount),
        )
        return {
            "received": True,
            "gateway": self.gateway_name,
            "client_id": client_id,
            "plan_code": plan_code,
            "last_transaction_id": cf_order_id,
        }


class StripeAdapter(PaymentGatewayAdapter):
    gateway_name = "stripe"

    def __init__(self) -> None:
        self.secret_key = str(os.getenv("STRIPE_SECRET_KEY") or "").strip()
        self.webhook_secret = str(os.getenv("STRIPE_WEBHOOK_SECRET") or "").strip()
        stripe.api_key = self.secret_key

    async def create_checkout_session(self, *, payload: CheckoutRequestData, request: Request, current_client: dict[str, Any]) -> dict[str, Any]:
        if not self.secret_key:
            raise HTTPException(status_code=500, detail="Stripe is not configured.")
        billing = await get_client_billing_snapshot(current_client["client_id"])
        if billing.get("access_blocked") and billing.get("billing_status") == "blocked":
            raise HTTPException(status_code=403, detail="This workspace is blocked. Contact the super admin.")
        plan = await _get_plan_config(payload.plan_code, duration_months=payload.duration_months, billing=billing)
        base_origin = _resolve_public_app_url(request)
        success_url = payload.success_url or f"{base_origin}/dashboard/billing?status=success&duration={int(plan['months'])}"
        cancel_url = payload.cancel_url or f"{base_origin}/dashboard/billing?status=cancelled"
        session = await asyncio.to_thread(
            stripe.checkout.Session.create,
            mode="payment",
            success_url=success_url,
            cancel_url=cancel_url,
            client_reference_id=current_client["client_id"],
            line_items=[
                {
                    "price_data": {
                        "currency": "inr",
                        "product_data": {"name": f"{plan['label']} ({int(plan['months'])} month plan)"},
                        "unit_amount": int(plan["price_inr"]) * 100,
                    },
                    "quantity": 1,
                }
            ],
            metadata={
                "client_id": current_client["client_id"],
                "plan_code": payload.plan_code,
                "duration_months": str(int(plan["months"])),
            },
            customer_email=current_client.get("email") or None,
        )
        return {
            "gateway": self.gateway_name,
            "url": session.url,
            "id": session.id,
            "planCode": payload.plan_code,
            "amount": plan["price_inr"],
            "durationMonths": int(plan["months"]),
        }

    async def verify_payment_signature(self, *, request: Request, raw_body: bytes) -> dict[str, Any]:
        signature = request.headers.get("stripe-signature", "")
        try:
            if self.webhook_secret:
                event = stripe.Webhook.construct_event(payload=raw_body, sig_header=signature, secret=self.webhook_secret)
            else:
                event = stripe.Event.construct_from(json.loads(raw_body.decode("utf-8")), self.secret_key)
            return dict(event)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail="Invalid Stripe webhook.") from exc

    async def process_webhook(self, *, request: Request) -> dict[str, Any]:
        raw_body = await request.body()
        event = await self.verify_payment_signature(request=request, raw_body=raw_body)
        event_type = str(event.get("type") or "")
        event_object = ((event.get("data") or {}).get("object") or {}) if isinstance(event.get("data"), dict) else {}
        client_id = str(
            event_object.get("client_reference_id")
            or (event_object.get("metadata") or {}).get("client_id")
            or ((event_object.get("subscription_details") or {}).get("metadata") or {}).get("client_id")
            or ""
        ).strip()
        plan_code = str(
            (event_object.get("metadata") or {}).get("plan_code")
            or ((event_object.get("subscription_details") or {}).get("metadata") or {}).get("plan_code")
            or "starter"
        ).strip().lower()
        duration_months = _sanitize_payment_duration(
            (event_object.get("metadata") or {}).get("duration_months")
            or ((event_object.get("subscription_details") or {}).get("metadata") or {}).get("duration_months")
        )
        status_value = str(event_object.get("status") or "active").strip().lower()
        subscription_id = str(event_object.get("subscription") or event_object.get("id") or "").strip() or None
        customer_id = str(event_object.get("customer") or "").strip() or None
        transaction_id = str(event_object.get("payment_intent") or event_object.get("id") or "").strip() or None
        if client_id and event_type == "checkout.session.completed":
            normalized_status = "active" if status_value in {"active", "paid", "complete", "completed"} else status_value
            if status_value in {"active", "paid", "complete", "completed"}:
                plan = await _get_plan_config(plan_code, duration_months=duration_months)
                await activate_paid_plan(client_id, plan_code, int(plan.get("months") or 1))
            await update_subscription_status(client_id, normalized_status)
            await update_client_payment_gateway_state(
                client_id,
                payment_gateway_used=self.gateway_name,
                gateway_customer_id=customer_id,
                gateway_subscription_id=subscription_id,
                last_transaction_id=transaction_id,
            )
        elif client_id and event_type in {"customer.subscription.created", "customer.subscription.updated"}:
            await update_subscription_status(client_id, status_value)
            await update_client_payment_gateway_state(
                client_id,
                payment_gateway_used=self.gateway_name,
                gateway_customer_id=customer_id,
                gateway_subscription_id=subscription_id,
                last_transaction_id=transaction_id,
            )
        elif client_id and event_type in {"customer.subscription.deleted", "customer.subscription.paused"}:
            await update_subscription_status(client_id, "canceled")
            await update_client_payment_gateway_state(
                client_id,
                payment_gateway_used=self.gateway_name,
                gateway_customer_id=customer_id,
                gateway_subscription_id=subscription_id,
                last_transaction_id=transaction_id,
            )
        return {
            "received": True,
            "gateway": self.gateway_name,
            "client_id": client_id or None,
            "plan_code": plan_code,
            "status": "active" if event_type == "checkout.session.completed" and status_value in {"active", "paid", "complete", "completed"} else status_value,
        }


def get_payment_gateway_adapter(forced_gateway: str | None = None) -> PaymentGatewayAdapter:
    gateway_name = str(forced_gateway or os.getenv("ACTIVE_PAYMENT_GATEWAY") or "cashfree").strip().lower()
    if gateway_name == "stripe":
        return StripeAdapter()
    if gateway_name == "cashfree":
        return CashfreeAdapter()
    raise HTTPException(status_code=500, detail="Unsupported ACTIVE_PAYMENT_GATEWAY configuration.")
