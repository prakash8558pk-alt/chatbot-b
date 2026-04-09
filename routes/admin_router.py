from fastapi import APIRouter


def build_admin_router() -> APIRouter:
    # Single-admin mode: secondary admin and team/staff management routes are disabled.
    return APIRouter()
