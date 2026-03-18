import httpx


async def send_crm_lead(client: dict, lead: dict) -> bool:
    webhook_url = (client.get("crm_webhook_url") or "").strip()
    if not webhook_url:
        return False

    async with httpx.AsyncClient(timeout=10.0) as http_client:
        response = await http_client.post(
            webhook_url,
            json={
                "client_id": client.get("client_id"),
                "business_name": client.get("business_name"),
                "lead": lead,
            },
        )
        response.raise_for_status()
    return True
