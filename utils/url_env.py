from urllib.parse import parse_qsl, urlencode, urlparse, urlsplit, urlunsplit

from fastapi import Request


def append_query_params(url: str, **params: str) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    for key, value in params.items():
        query[key] = value
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def parse_csv_env(value: str | None) -> list[str]:
    if not value:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


def normalize_public_url(value: str | None) -> str:
    candidate = (value or "").strip().rstrip("/")
    if not candidate:
        return ""
    if not candidate.startswith(("http://", "https://")):
        return ""
    return candidate


def build_https_url_from_host(value: str | None) -> str:
    candidate = (value or "").strip().rstrip("/")
    if not candidate:
        return ""
    if candidate.startswith(("http://", "https://")):
        return normalize_public_url(candidate)
    return f"https://{candidate}"


def extract_host_from_url(value: str | None) -> str:
    normalized_url = normalize_public_url(value)
    if not normalized_url:
        return ""
    try:
        parsed = urlparse(normalized_url)
    except ValueError:
        return ""
    return (parsed.hostname or "").strip().lower()


def configured_public_urls(*, env_getter) -> list[str]:
    env_keys = (
        "APP_PUBLIC_URL",
        "FRONTEND_PUBLIC_URL",
        "BACKEND_PUBLIC_URL",
        "PUBLIC_BACKEND_URL",
        "NEXT_PUBLIC_APP_URL",
        "RENDER_EXTERNAL_URL",
    )
    values = [normalize_public_url(env_getter(key)) for key in env_keys]
    values.extend(
        build_https_url_from_host(env_getter(key))
        for key in ("RAILWAY_PUBLIC_DOMAIN", "VERCEL_PROJECT_PRODUCTION_URL", "VERCEL_URL")
    )
    values.extend(normalize_public_url(item) for item in parse_csv_env(env_getter("FRONTEND_PUBLIC_URLS")))
    values.extend(normalize_public_url(item) for item in parse_csv_env(env_getter("BACKEND_PUBLIC_URLS")))
    seen: set[str] = set()
    ordered: list[str] = []
    for value in values:
        if value and value not in seen:
            seen.add(value)
            ordered.append(value)
    return ordered


def load_allowed_origins(*, env_getter) -> list[str]:
    origins = configured_public_urls(env_getter=env_getter)
    extra = [normalize_public_url(item) for item in parse_csv_env(env_getter("CORS_ALLOWED_ORIGINS"))]
    return [value for value in origins + extra if value]


def load_allowed_hosts(*, env_getter) -> list[str]:
    configured_hosts = [extract_host_from_url(item) for item in configured_public_urls(env_getter=env_getter)]
    extra_hosts = [item.strip().lower() for item in parse_csv_env(env_getter("ALLOWED_HOSTS"))]
    return [host for host in configured_hosts + extra_hosts if host]


def resolve_allowed_origin(request: Request, *, allowed_origins: list[str]) -> str | None:
    origin = (request.headers.get("origin") or "").strip().rstrip("/")
    if origin and origin in allowed_origins:
        return origin
    referer = (request.headers.get("referer") or "").strip()
    if referer:
        try:
            parsed = urlparse(referer)
            referer_origin = f"{parsed.scheme}://{parsed.netloc}".rstrip("/")
            if referer_origin in allowed_origins:
                return referer_origin
        except ValueError:
            return None
    return None


def cors_headers_for_origin(origin: str | None, *, allow_credentials: bool) -> dict[str, str]:
    headers = {
        "Access-Control-Allow-Origin": origin or "",
        "Access-Control-Allow-Methods": "GET, POST, PUT, PATCH, DELETE, OPTIONS",
        "Access-Control-Allow-Headers": "Authorization, Content-Type, Accept",
        "Vary": "Origin",
    }
    if allow_credentials:
        headers["Access-Control-Allow-Credentials"] = "true"
    return headers
