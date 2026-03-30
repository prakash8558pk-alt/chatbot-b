from typing import Any

from security import sanitize_text


def normalize_revision(value: str | None) -> str:
    return sanitize_text(value, max_length=120) or "legacy"


def client_settings_revision(client: dict[str, Any] | None) -> str:
    if not client:
        return "legacy"
    return normalize_revision(client.get("updated_at"))


def widget_settings_revision(widget_preferences: dict[str, Any] | None, client: dict[str, Any] | None) -> str:
    if widget_preferences and widget_preferences.get("updated_at"):
        return normalize_revision(widget_preferences.get("updated_at"))
    return client_settings_revision(client)

