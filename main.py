from env_loader import load_backend_env
from logging_utils import setup_backend_logging
from runtime_env import validate_backend_environment

load_backend_env()
setup_backend_logging()
validate_backend_environment()

from fastapi import FastAPI
from services.app_factory import create_app


app: FastAPI = create_app()


__all__ = ["app", "create_app"]
