import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Any

from dotenv import load_dotenv
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel

from chat_memory import delete_cache_values, get_json_cache, set_json_cache
from database import create_client, get_client_by_id, get_client_by_phone_number, normalize_phone_number

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

JWT_SECRET = os.getenv("JWT_SECRET", "change-this-secret-in-production")
JWT_ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("JWT_EXPIRE_MINUTES", "1440"))
AUTH_CACHE_TTL_SECONDS = 300
MPIN_REGEX = re.compile(r"^\d{6}$")

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/auth/login")
password_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


class CheckPhonePayload(BaseModel):
    phone_number: str


class RegisterPayload(BaseModel):
    phone_number: str
    business_name: str
    name: str
    m_pin: str


class LoginPayload(BaseModel):
    phone_number: str
    m_pin: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    client_id: str
    business_name: str


def _client_cache_key(client_id: str) -> str:
    return f"auth:client:{client_id}"


def _phone_cache_key(phone_number: str) -> str:
    return f"auth:phone:{phone_number}"


def _validate_phone_number(phone_number: str) -> str:
    normalized = normalize_phone_number(phone_number)
    if not normalized:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Phone number is required.")
    return normalized


def _validate_m_pin(m_pin: str) -> str:
    candidate = (m_pin or "").strip()
    if not MPIN_REGEX.fullmatch(candidate):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="M-PIN must be exactly 6 digits.")
    return candidate


def _hash_m_pin(m_pin: str) -> str:
    return password_context.hash(_validate_m_pin(m_pin))


def _verify_m_pin(plain_m_pin: str, m_pin_hash: str | None) -> bool:
    if not m_pin_hash:
        return False
    return password_context.verify(_validate_m_pin(plain_m_pin), m_pin_hash)


def create_access_token(client_id: str) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    payload = {"sub": client_id, "exp": expires_at}
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


async def decode_access_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        client_id = payload.get("sub")
        if not client_id:
            raise credentials_error
    except JWTError as exc:
        raise credentials_error from exc

    cache_key = _client_cache_key(str(client_id))
    cached_client = await get_json_cache(cache_key)
    if isinstance(cached_client, dict):
        return cached_client

    client = await get_client_by_id(str(client_id))
    if not client:
        raise credentials_error
    await set_json_cache(cache_key, client, AUTH_CACHE_TTL_SECONDS)
    return client


async def check_phone_exists(payload: CheckPhonePayload) -> dict[str, bool]:
    phone_number = _validate_phone_number(payload.phone_number)
    cached = await get_json_cache(_phone_cache_key(phone_number))
    if isinstance(cached, dict) and "exists" in cached:
        return {"exists": bool(cached["exists"])}

    exists = await get_client_by_phone_number(phone_number) is not None
    result = {"exists": exists}
    await set_json_cache(_phone_cache_key(phone_number), result, AUTH_CACHE_TTL_SECONDS)
    return result


async def register_client(payload: RegisterPayload) -> dict[str, str]:
    phone_number = _validate_phone_number(payload.phone_number)
    existing_client = await get_client_by_phone_number(phone_number)
    if existing_client:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Phone number is already registered.")

    client = await create_client(
        phone_number=phone_number,
        business_name=payload.business_name,
        name=payload.name,
        m_pin_hash=_hash_m_pin(payload.m_pin),
    )
    await set_json_cache(_client_cache_key(client["client_id"]), client, AUTH_CACHE_TTL_SECONDS)
    await set_json_cache(_phone_cache_key(phone_number), {"exists": True}, AUTH_CACHE_TTL_SECONDS)
    token = create_access_token(client["client_id"])
    return {
        "access_token": token,
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


async def login_client(payload: LoginPayload) -> dict[str, str]:
    phone_number = _validate_phone_number(payload.phone_number)
    client = await get_client_by_phone_number(phone_number)
    if not client or not _verify_m_pin(payload.m_pin, client.get("m_pin_hash")):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid phone number or M-PIN.")

    await set_json_cache(_client_cache_key(client["client_id"]), client, AUTH_CACHE_TTL_SECONDS)
    await set_json_cache(_phone_cache_key(phone_number), {"exists": True}, AUTH_CACHE_TTL_SECONDS)
    token = create_access_token(client["client_id"])
    return {
        "access_token": token,
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


async def invalidate_client_auth_cache(client_id: str, phone_number: str | None = None) -> None:
    keys = [_client_cache_key(client_id)]
    normalized_phone = normalize_phone_number(phone_number)
    if normalized_phone:
        keys.append(_phone_cache_key(normalized_phone))
    await delete_cache_values(keys)


async def get_current_client(token: Annotated[str, Depends(oauth2_scheme)]) -> dict[str, Any]:
    return await decode_access_token(token)


async def get_current_client_by_id(client_id: str) -> dict[str, Any] | None:
    return await get_client_by_id(client_id)
