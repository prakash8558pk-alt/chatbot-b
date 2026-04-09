import os
from functools import lru_cache
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from env_loader import load_backend_env


DEFAULT_JWT_SECRET = "change-this-secret-in-production"
PRODUCTION_ENVIRONMENT_NAMES = {"prod", "production"}
PLACEHOLDER_SECRET_FRAGMENTS = (
    "replace-with",
    "change-this",
    "example",
    "your-",
)


def _looks_like_placeholder_secret(value: str) -> bool:
    candidate = str(value or "").strip().lower()
    if not candidate:
        return False
    return any(fragment in candidate for fragment in PLACEHOLDER_SECRET_FRAGMENTS)


def _env_flag_from_mapping(values: dict[str, Any], name: str, default: bool) -> bool:
    raw = str(values.get(name, "1" if default else "0")).strip().lower()
    return raw in {"1", "true", "yes", "on"}


class BackendEnvironment(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    environment_name: str = Field(default="development")
    render_flag: str = Field(default="")
    local_sqlite_enabled: bool = False
    local_redis_enabled: bool = False
    jwt_secret: str
    auth_secret: str = Field(default="")
    nextauth_secret: str = Field(default="")
    cors_allowed_origins: str = Field(default="")
    app_public_url: str = Field(default="")
    frontend_public_url: str = Field(default="")
    turso_database_url: str = Field(default="")
    turso_auth_token: str = Field(default="")
    upstash_redis_rest_url: str = Field(default="")
    upstash_redis_rest_token: str = Field(default="")
    realtime_redis_url: str = Field(default="")
    openai_api_key: str = Field(default="")
    cloudinary_cloud_name: str = Field(default="")
    cloudinary_api_key: str = Field(default="")
    cloudinary_api_secret: str = Field(default="")
    cashfree_app_id: str = Field(default="")
    cashfree_secret_key: str = Field(default="")
    google_client_id: str = Field(default="")
    google_client_secret: str = Field(default="")
    whatsapp_gateway_url: str = Field(default="")
    whatsapp_gateway_key: str = Field(default="")
    whatsapp_internal_secret: str = Field(default="")
    ably_api_key: str = Field(default="")
    realtime_backend: str = Field(default="dual")

    @property
    def is_production(self) -> bool:
        return self.environment_name in PRODUCTION_ENVIRONMENT_NAMES or self.render_flag == "true"

    @model_validator(mode="after")
    def _validate_required_runtime(self) -> "BackendEnvironment":
        if not self.jwt_secret and not self.auth_secret and not self.nextauth_secret:
            raise ValueError("JWT_SECRET (or AUTH_SECRET / NEXTAUTH_SECRET) is required.")
        effective_jwt_secret = self.jwt_secret or self.auth_secret or self.nextauth_secret
        if self.is_production and effective_jwt_secret == DEFAULT_JWT_SECRET:
            raise ValueError("JWT_SECRET must not use the default production placeholder.")
        if self.is_production and _looks_like_placeholder_secret(effective_jwt_secret):
            raise ValueError("JWT_SECRET must be a real production secret, not an example placeholder.")

        if not self.cors_allowed_origins and not self.frontend_public_url and not self.app_public_url:
            raise ValueError("CORS_ALLOWED_ORIGINS or FRONTEND_PUBLIC_URL or APP_PUBLIC_URL must be configured.")

        if not self.local_sqlite_enabled:
            if not self.turso_database_url:
                raise ValueError("TURSO_DATABASE_URL is required when LOCAL_SQLITE_ENABLED is false.")
            if not self.turso_auth_token:
                raise ValueError("TURSO_AUTH_TOKEN is required when LOCAL_SQLITE_ENABLED is false.")

        if not self.local_redis_enabled:
            if not self.upstash_redis_rest_url:
                raise ValueError("UPSTASH_REDIS_REST_URL is required when LOCAL_REDIS_ENABLED is false.")
            if not self.upstash_redis_rest_token:
                raise ValueError("UPSTASH_REDIS_REST_TOKEN is required when LOCAL_REDIS_ENABLED is false.")

        optional_feature_groups = {
            "Cloudinary": {
                "CLOUDINARY_CLOUD_NAME": self.cloudinary_cloud_name,
                "CLOUDINARY_API_KEY": self.cloudinary_api_key,
                "CLOUDINARY_API_SECRET": self.cloudinary_api_secret,
            },
            "Cashfree": {
                "CASHFREE_APP_ID": self.cashfree_app_id,
                "CASHFREE_SECRET_KEY": self.cashfree_secret_key,
            },
            "Google auth": {
                "GOOGLE_CLIENT_ID": self.google_client_id,
                "GOOGLE_CLIENT_SECRET": self.google_client_secret,
            },
            "WhatsApp gateway": {
                "WHATSAPP_GATEWAY_URL": self.whatsapp_gateway_url,
                "WHATSAPP_GATEWAY_KEY": self.whatsapp_gateway_key,
                "WHATSAPP_INTERNAL_SECRET": self.whatsapp_internal_secret,
            },
        }
        incomplete_groups: list[str] = []
        for group_name, group_values in optional_feature_groups.items():
            provided_keys = [key for key, value in group_values.items() if str(value or "").strip()]
            if provided_keys and len(provided_keys) != len(group_values):
                missing_keys = [key for key, value in group_values.items() if not str(value or "").strip()]
                incomplete_groups.append(f"{group_name}: missing {', '.join(missing_keys)}")
        if incomplete_groups:
            raise ValueError(
                "Optional integrations are partially configured. Complete the full integration or remove the partial values: "
                + " | ".join(incomplete_groups)
            )

        if self.is_production:
            placeholder_secret_groups = {
                "TURSO_AUTH_TOKEN": self.turso_auth_token,
                "UPSTASH_REDIS_REST_TOKEN": self.upstash_redis_rest_token,
                "OPENAI_API_KEY": self.openai_api_key,
                "CLOUDINARY_API_KEY": self.cloudinary_api_key,
                "CLOUDINARY_API_SECRET": self.cloudinary_api_secret,
                "CASHFREE_SECRET_KEY": self.cashfree_secret_key,
                "GOOGLE_CLIENT_SECRET": self.google_client_secret,
                "WHATSAPP_GATEWAY_KEY": self.whatsapp_gateway_key,
                "WHATSAPP_INTERNAL_SECRET": self.whatsapp_internal_secret,
                "ABLY_API_KEY": self.ably_api_key,
            }
            invalid_placeholders = [
                key for key, value in placeholder_secret_groups.items() if value and _looks_like_placeholder_secret(value)
            ]
            if invalid_placeholders:
                raise ValueError(
                    "Production secrets still use example placeholder values: " + ", ".join(invalid_placeholders)
                )

        if self.realtime_backend == "ably" and not self.ably_api_key:
            raise ValueError("ABLY_API_KEY is required when REALTIME_BACKEND is set to 'ably'.")
        if self.realtime_backend in {"dual", "broker"} and not self.realtime_redis_url:
            raise ValueError("REALTIME_REDIS_URL or REDIS_URL or UPSTASH_REDIS_URL is required when REALTIME_BACKEND is broker/dual.")

        return self


def _build_env_payload(overrides: dict[str, str | None] | None = None) -> dict[str, Any]:
    load_backend_env()
    env = dict(os.environ)
    if overrides:
        for key, value in overrides.items():
            if value is None:
                env.pop(key, None)
            else:
                env[key] = value

    environment_name = (
        env.get("ENVIRONMENT")
        or env.get("APP_ENV")
        or env.get("NODE_ENV")
        or "development"
    ).strip().lower()
    local_sqlite_enabled = _env_flag_from_mapping(env, "LOCAL_SQLITE_ENABLED", environment_name == "development")
    local_redis_enabled = _env_flag_from_mapping(env, "LOCAL_REDIS_ENABLED", environment_name == "development")

    return {
        "environment_name": environment_name,
        "render_flag": str(env.get("RENDER") or "").strip().lower(),
        "local_sqlite_enabled": local_sqlite_enabled,
        "local_redis_enabled": local_redis_enabled,
        "jwt_secret": str(env.get("JWT_SECRET") or "").strip(),
        "auth_secret": str(env.get("AUTH_SECRET") or "").strip(),
        "nextauth_secret": str(env.get("NEXTAUTH_SECRET") or "").strip(),
        "cors_allowed_origins": str(env.get("CORS_ALLOWED_ORIGINS") or "").strip(),
        "app_public_url": str(env.get("APP_PUBLIC_URL") or "").strip(),
        "frontend_public_url": str(env.get("FRONTEND_PUBLIC_URL") or "").strip(),
        "turso_database_url": str(env.get("TURSO_DATABASE_URL") or "").strip(),
        "turso_auth_token": str(env.get("TURSO_AUTH_TOKEN") or "").strip(),
        "upstash_redis_rest_url": str(env.get("UPSTASH_REDIS_REST_URL") or "").strip(),
        "upstash_redis_rest_token": str(env.get("UPSTASH_REDIS_REST_TOKEN") or "").strip(),
        "realtime_redis_url": str(
            env.get("REALTIME_REDIS_URL")
            or env.get("REDIS_URL")
            or env.get("UPSTASH_REDIS_URL")
            or ""
        ).strip(),
        "openai_api_key": str(env.get("OPENAI_API_KEY") or "").strip(),
        "cloudinary_cloud_name": str(env.get("CLOUDINARY_CLOUD_NAME") or "").strip(),
        "cloudinary_api_key": str(env.get("CLOUDINARY_API_KEY") or "").strip(),
        "cloudinary_api_secret": str(env.get("CLOUDINARY_API_SECRET") or "").strip(),
        "cashfree_app_id": str(env.get("CASHFREE_APP_ID") or "").strip(),
        "cashfree_secret_key": str(env.get("CASHFREE_SECRET_KEY") or "").strip(),
        "google_client_id": str(env.get("GOOGLE_CLIENT_ID") or "").strip(),
        "google_client_secret": str(env.get("GOOGLE_CLIENT_SECRET") or "").strip(),
        "whatsapp_gateway_url": str(env.get("WHATSAPP_GATEWAY_URL") or "").strip(),
        "whatsapp_gateway_key": str(env.get("WHATSAPP_GATEWAY_KEY") or "").strip(),
        "whatsapp_internal_secret": str(env.get("WHATSAPP_INTERNAL_SECRET") or "").strip(),
        "ably_api_key": str(env.get("ABLY_API_KEY") or "").strip(),
        "realtime_backend": str(env.get("REALTIME_BACKEND") or "dual").strip().lower(),
    }


def build_backend_environment(overrides: dict[str, str | None] | None = None) -> BackendEnvironment:
    try:
        return BackendEnvironment.model_validate(_build_env_payload(overrides))
    except ValidationError as exc:
        raise RuntimeError(f"Backend environment validation failed: {exc}") from exc


@lru_cache(maxsize=1)
def validate_backend_environment() -> BackendEnvironment:
    return build_backend_environment()
