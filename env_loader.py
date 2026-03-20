from pathlib import Path

from dotenv import load_dotenv

_ENV_LOADED = False


def load_backend_env() -> None:
    global _ENV_LOADED
    if _ENV_LOADED:
        return

    backend_dir = Path(__file__).resolve().parent
    for candidate in (backend_dir / ".env", backend_dir.parent / ".env"):
        if candidate.exists():
            load_dotenv(candidate, override=False)

    _ENV_LOADED = True
