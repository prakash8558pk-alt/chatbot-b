from datetime import datetime, timezone

import httpx


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def send_crm_lead(client: dict, lead: dict, *, event_type: str = "lead.captured", is_test: bool = False) -> bool:
    destinations = []
    webhook_url = (client.get("crm_webhook_url") or "").strip()
    sheets_url = (client.get("google_sheets_webhook_url") or "").strip()
    if webhook_url:
        destinations.append(webhook_url)
    if sheets_url and sheets_url not in destinations:
        destinations.append(sheets_url)

    if not destinations:
        return False

    payload = {
        "event": event_type,
        "sent_at": _utc_now_iso(),
        "test": is_test,
        "client_id": client.get("client_id"),
        "business_name": client.get("business_name"),
        "client": {
            "client_id": client.get("client_id"),
            "business_name": client.get("business_name"),
            "phone_number": client.get("phone_number"),
        },
        "lead": lead,
    }

    async with httpx.AsyncClient(timeout=10.0) as http_client:
        for destination in destinations:
            response = await http_client.post(
                destination,
                json=payload,
            )
            response.raise_for_status()
    return True
