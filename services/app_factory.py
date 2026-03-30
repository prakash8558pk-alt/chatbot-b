from fastapi import FastAPI

from services.runtime_core import app as runtime_app


def create_app() -> FastAPI:
    return runtime_app


app: FastAPI = create_app()


__all__ = ["app", "create_app"]
