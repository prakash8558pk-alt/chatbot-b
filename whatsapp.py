import os
from pathlib import Path

import httpx
from dotenv import load_dotenv
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import PlainTextResponse

from ai_engine import generate_ai_reply
from database import find_client_by_phone
from security import rate_limit_session

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

router = APIRouter()


async def _send_whatsapp_reply(phone_number_id: str, recipient: str, message: str) -> None:
    access_token = os.getenv("WHATSAPP_ACCESS_TOKEN")
    if not access_token:
        raise HTTPException(status_code=500, detail="WhatsApp access token is not configured.")
    async with httpx.AsyncClient(timeout=10.0) as http_client:
        response = await http_client.post(
            f"https://graph.facebook.com/v22.0/{phone_number_id}/messages",
            headers={"Authorization": f"Bearer {access_token}"},
            json={
                "messaging_product": "whatsapp",
                "to": recipient,
                "type": "text",
                "text": {"body": message},
            },
        )
        response.raise_for_status()


@router.get("/webhook/whatsapp")
async def verify_whatsapp_webhook(request: Request):
    verify_token = request.query_params.get("hub.verify_token")
    challenge = request.query_params.get("hub.challenge")
    mode = request.query_params.get("hub.mode")
    if mode == "subscribe" and verify_token == os.getenv("WHATSAPP_VERIFY_TOKEN"):
        return PlainTextResponse(challenge or "")
    raise HTTPException(status_code=403, detail="Invalid WhatsApp verification token.")


@router.post("/webhook/whatsapp")
async def receive_whatsapp_webhook(request: Request) -> dict:
    payload = await request.json()
    for entry in payload.get("entry", []):
        for change in entry.get("changes", []):
            value = change.get("value", {})
            metadata = value.get("metadata", {})
            phone_number_id = metadata.get("phone_number_id")
            display_phone_number = metadata.get("display_phone_number")
            client = await find_client_by_phone(display_phone_number)
            if not client:
                continue

            for message in value.get("messages", []):
                if message.get("type") != "text":
                    continue
                sender_phone = message.get("from")
                body = message.get("text", {}).get("body", "").strip()
                if not sender_phone or not body:
                    continue

                await rate_limit_session(sender_phone, "whatsapp")
                result = await generate_ai_reply(
                    client_id=client["client_id"],
                    session_id=sender_phone,
                    user_message=body,
                    page_url="whatsapp",
                )
                if phone_number_id:
                    await _send_whatsapp_reply(phone_number_id, sender_phone, result["reply"])
    return {"status": "ok"}
