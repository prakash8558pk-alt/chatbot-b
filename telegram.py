import os

import httpx

from env_loader import load_backend_env

load_backend_env()


async def send_telegram_message(message: str, chat_id: str | None = None) -> bool:
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN")
    target_chat_id = chat_id or os.getenv("TELEGRAM_CHAT_ID")
    if not bot_token or not target_chat_id:
        return False

    async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.post(
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            json={"chat_id": target_chat_id, "text": message},
        )
        response.raise_for_status()
    return True
