import base64
import hashlib
import json
import os
from typing import Any

from fastapi import HTTPException
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


def _payload_secret() -> str:
    return (os.getenv("WHATSAPP_PAYLOAD_ENCRYPTION_KEY") or "").strip()


def whatsapp_payload_encryption_enabled() -> bool:
    return bool(_payload_secret())


def _payload_key() -> bytes:
    return hashlib.sha256(_payload_secret().encode("utf-8")).digest()


def _urlsafe_b64decode(value: str) -> bytes:
    padded = value + "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(padded.encode("utf-8"))


def _urlsafe_b64encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("utf-8").rstrip("=")


def encrypt_whatsapp_payload(payload: dict[str, Any] | None) -> dict[str, Any] | None:
    if payload is None:
        return None
    if not whatsapp_payload_encryption_enabled():
        return payload

    nonce = os.urandom(12)
    aesgcm = AESGCM(_payload_key())
    plaintext = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    ciphertext = aesgcm.encrypt(nonce, plaintext, None)
    return {"payload": _urlsafe_b64encode(nonce + ciphertext)}


def decrypt_whatsapp_payload(payload: Any) -> dict[str, Any]:
    if isinstance(payload, dict) and not whatsapp_payload_encryption_enabled():
        return payload

    if not whatsapp_payload_encryption_enabled():
        raise HTTPException(status_code=400, detail="Invalid WhatsApp payload.")

    token = ""
    if isinstance(payload, dict):
        token = str(payload.get("payload") or "").strip()
    if not token:
        raise HTTPException(status_code=400, detail="Encrypted WhatsApp payload is required.")

    try:
        raw = _urlsafe_b64decode(token)
        nonce = raw[:12]
        ciphertext = raw[12:]
        plaintext = AESGCM(_payload_key()).decrypt(nonce, ciphertext, None)
        data = json.loads(plaintext.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=400, detail="Unable to decrypt WhatsApp payload.") from exc

    if not isinstance(data, dict):
        raise HTTPException(status_code=400, detail="Invalid decrypted WhatsApp payload.")
    return data
