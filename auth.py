import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated

from dotenv import load_dotenv
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel, EmailStr

from database import create_client, get_client_by_email, get_client_by_id

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

JWT_SECRET = os.getenv("JWT_SECRET", "change-this-secret-in-production")
JWT_ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("JWT_EXPIRE_MINUTES", "1440"))

password_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/auth/login")


class RegisterPayload(BaseModel):
    business_name: str
    email: EmailStr
    password: str
    phone: str | None = None
    telegram_chat_id: str | None = None


class LoginPayload(BaseModel):
    email: EmailStr
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    client_id: str
    business_name: str


def hash_password(password: str) -> str:
    return password_context.hash(password)


def verify_password(plain_password: str, password_hash: str) -> bool:
    return password_context.verify(plain_password, password_hash)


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


def register_client(payload: RegisterPayload) -> dict[str, str]:
    existing_client = get_client_by_email(payload.email)
    if existing_client:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Email is already registered.")
    if len(payload.password) < 8:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Password must be at least 8 characters.")
    client = create_client(
        business_name=payload.business_name,
        email=payload.email,
        password_hash=hash_password(payload.password),
        phone=payload.phone,
        telegram_chat_id=payload.telegram_chat_id,
    )
    token = create_access_token(client["client_id"])
    return {
        "access_token": token,
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


def login_client(payload: LoginPayload) -> dict[str, str]:
    client = get_client_by_email(payload.email)
    if not client or not verify_password(payload.password, client["password_hash"]):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid email or password.")
    token = create_access_token(client["client_id"])
    return {
        "access_token": token,
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


def get_current_client(token: Annotated[str, Depends(oauth2_scheme)]) -> dict:
    return decode_access_token(token)
