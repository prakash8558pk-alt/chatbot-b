import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Any

import firebase_admin
from dotenv import load_dotenv
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from firebase_admin import auth as firebase_auth
from firebase_admin import credentials
from jose import JWTError, jwt
from pydantic import BaseModel, EmailStr

from database import create_client, get_client_by_email, get_client_by_id

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

JWT_SECRET = os.getenv("JWT_SECRET", "change-this-secret-in-production")
JWT_ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("JWT_EXPIRE_MINUTES", "1440"))
FIREBASE_PROJECT_ID = os.getenv("FIREBASE_PROJECT_ID", "").strip()
FIREBASE_CLIENT_EMAIL = os.getenv("FIREBASE_CLIENT_EMAIL", "").strip()
FIREBASE_PRIVATE_KEY = os.getenv("FIREBASE_PRIVATE_KEY", "").replace("\\n", "\n").strip()

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/auth/google")


class GoogleTokenPayload(BaseModel):
    id_token: str


class GoogleRegistrationPayload(BaseModel):
    id_token: str
    business_name: str
    phone_number: str | None = None


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    client_id: str
    business_name: str


class GoogleAuthResponse(BaseModel):
    exists: bool
    email: EmailStr
    display_name: str | None = None
    access_token: str | None = None
    token_type: str | None = None
    client_id: str | None = None
    business_name: str | None = None


def _get_firebase_app() -> firebase_admin.App:
    if firebase_admin._apps:
        return firebase_admin.get_app()
    if not FIREBASE_PROJECT_ID or not FIREBASE_CLIENT_EMAIL or not FIREBASE_PRIVATE_KEY:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Firebase Admin credentials are not configured on the server.",
        )
    firebase_credentials = credentials.Certificate(
        {
            "type": "service_account",
            "project_id": FIREBASE_PROJECT_ID,
            "private_key": FIREBASE_PRIVATE_KEY,
            "client_email": FIREBASE_CLIENT_EMAIL,
            "token_uri": "https://oauth2.googleapis.com/token",
        }
    )
    return firebase_admin.initialize_app(firebase_credentials)


def verify_google_id_token(id_token: str) -> dict[str, Any]:
    candidate = (id_token or "").strip()
    if not candidate:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Missing Google identity token.")
    try:
        app = _get_firebase_app()
        decoded = firebase_auth.verify_id_token(candidate, app=app)
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid Google identity token.") from exc

    email = str(decoded.get("email") or "").strip().lower()
    if not email:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Google account email is missing.")
    return {
        "email": email,
        "display_name": str(decoded.get("name") or "").strip() or None,
        "firebase_uid": str(decoded.get("uid") or "").strip() or None,
    }


def create_access_token(email: str) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    payload = {"sub": email.strip().lower(), "exp": expires_at}
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def decode_access_token(token: str) -> dict[str, Any]:
    credentials_error = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token.",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        email = payload.get("sub")
        if not email:
            raise credentials_error
    except JWTError as exc:
        raise credentials_error from exc

    client = get_client_by_email(email)
    if not client:
        raise credentials_error
    return client


def authenticate_google_user(payload: GoogleTokenPayload) -> dict[str, Any]:
    identity = verify_google_id_token(payload.id_token)
    client = get_client_by_email(identity["email"])
    if not client:
        return {
            "exists": False,
            "email": identity["email"],
            "display_name": identity.get("display_name"),
        }

    token = create_access_token(client["email"])
    return {
        "exists": True,
        "email": client["email"],
        "display_name": identity.get("display_name"),
        "access_token": token,
        "token_type": "bearer",
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


def register_google_client(payload: GoogleRegistrationPayload) -> dict[str, str]:
    identity = verify_google_id_token(payload.id_token)
    existing_client = get_client_by_email(identity["email"])
    if existing_client:
        token = create_access_token(existing_client["email"])
        return {
            "access_token": token,
            "client_id": existing_client["client_id"],
            "business_name": existing_client["business_name"],
        }

    business_name = payload.business_name.strip() or identity.get("display_name") or "Business"
    client = create_client(
        business_name=business_name,
        email=identity["email"],
        phone_number=payload.phone_number,
    )
    token = create_access_token(client["email"])
    return {
        "access_token": token,
        "client_id": client["client_id"],
        "business_name": client["business_name"],
    }


def get_current_client(token: Annotated[str, Depends(oauth2_scheme)]) -> dict[str, Any]:
    return decode_access_token(token)
