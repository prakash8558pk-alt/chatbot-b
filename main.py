from fastapi import FastAPI

from services.app_factory import create_app


app: FastAPI = create_app()


__all__ = ["app", "create_app"]
