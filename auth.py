import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated

from dotenv import load_dotenv
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel, EmailStr

from database import create_client, get_client_by_email, get_client_by_id, get_client_by_phone_number, update_client_m_pin

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

JWT_SECRET = os.getenv("JWT_SECRET", "change-this-secret-in-production")
JWT_ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("JWT_EXPIRE_MINUTES", "1440"))
MPIN_REGEX = re.compile(r"^\d{6}$")

password_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/auth/login-mpin")


class CheckPhonePayload(BaseModel):
    phone_number: str


class RegisterPayload(BaseModel):
    phone_number: str
    business_name: str
    email: EmailStr
    m_pin: str


class LoginMPINPayload(BaseModel):
    phone_number: str
    m_pin: str


class ResetMPINPayload(BaseModel):
    phone_number: str
    new_m_pin: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    client_id: str
    business_name: str


def _validate_m_pin(m_pin: str, *, field_name: str) -> str:
    candidate = (m_pin or "").strip()
    if not MPIN_REGEX.fullmatch(candidate):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"{field_name} must be exactly 6 digits.",
        )
    return candidate


def hash_m_pin(m_pin: str) -> str:
    return password_context.hash(_validate_m_pin(m_pin, field_name="M-PIN"))


def verify_m_pin(plain_m_pin: str, m_pin_hash: str) -> bool:
    return password_context.verify(_validate_m_pin(plain_m_pin, field_name="M-PIN"), m_pin_hash)


def create_access_token(client_id: str) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    payload = {"sub": client_id, "exp": expires_at}
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def decode_access_token(token: str) -> dict:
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

    client = get_client_by_id(client_id)
    if not client:
        raise credentials_error
    return client


def check_phone_exists(payload: CheckPhonePayload) -> dict[str, bool]:
    return {"exists": get_client_by_phone_number(payload.phone_number) is not None}


def register_client(payload: RegisterPayload) -> dict[str, str]:
    existing_phone_client = get_client_by_phone_number(payload.phone_number)
    if existing_phone_client:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Phone number is already registered.")
    existing_client = get_client_by_email(payload.email)
    if existing_client:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email is already registered.")

    client = create_client(
        business_name=payload.business_name,
        email=payload.email,
        m_pin_hash=hash_m_pin(payload.m_pin),
        phone_number=payload.phone_number,
    )
    token = create_access_token(client["client_id"])
    return {
        "access_token": token,
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


def login_client_with_m_pin(payload: LoginMPINPayload) -> dict[str, str]:
    client = get_client_by_phone_number(payload.phone_number)
    if not client or not verify_m_pin(payload.m_pin, client["m_pin_hash"]):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid phone number or M-PIN.")
    token = create_access_token(client["client_id"])
    return {
        "access_token": token,
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


def reset_client_m_pin(payload: ResetMPINPayload) -> dict[str, str]:
    client = get_client_by_phone_number(payload.phone_number)
    if not client:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Phone number is not registered.")
    updated_client = update_client_m_pin(client["client_id"], hash_m_pin(payload.new_m_pin))
    if not updated_client:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Client not found.")
    token = create_access_token(updated_client["client_id"])
    return {
        "access_token": token,
        "client_id": updated_client["client_id"],
        "business_name": updated_client["business_name"],
    }


def get_current_client(token: Annotated[str, Depends(oauth2_scheme)]) -> dict:
    return decode_access_token(token)
