from security import sanitize_text


def mask_secret(value: str | None, *, keep_last: int = 4, min_visible: int = 0) -> str:
    raw = sanitize_text(value, max_length=255)
    if not raw:
        return ""
    compact = "".join(character for character in raw if not character.isspace())
    if len(compact) <= max(keep_last, min_visible):
        return "*" * max(len(compact), 4)
    return f"{'*' * max(len(compact) - keep_last, 4)}{compact[-keep_last:]}"


def mask_email(value: str | None) -> str:
    raw = sanitize_text(value, max_length=255)
    if not raw or "@" not in raw:
        return ""
    local, domain = raw.split("@", 1)
    if not local:
        return f"***@{domain}"
    visible = local[:1]
    return f"{visible}{'*' * max(len(local) - 1, 3)}@{domain}"


def mask_upi_id(value: str | None) -> str:
    raw = sanitize_text(value, max_length=120)
    if not raw:
        return ""
    handle, sep, provider = raw.partition("@")
    if not sep:
        return mask_secret(raw, keep_last=2)
    visible = handle[:1] if handle else ""
    return f"{visible}{'*' * max(len(handle) - 1, 3)}@{provider}"

