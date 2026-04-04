import logging
from typing import Any, Callable

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from pydantic import BaseModel

from auth import (
    SuperAdminLoginPayload,
    SuperAdminTokenResponse,
    accept_staff_invite_token,
    _validate_email,
    get_current_client,
    get_current_super_admin,
    login_super_admin,
)
from database import (
    activate_paid_plan,
    apply_client_billing_overrides,
    block_client_access,
    count_team_seats_in_use,
    create_staff_invite,
    get_client_by_id,
    get_plan_team_seat_limit,
    get_pricing_catalog,
    get_site_branding_snapshot,
    get_staff_invite_by_id,
    get_staff_permissions,
    grant_manual_subscription_override,
    list_all_client_accounts,
    list_staff_invites,
    list_staff_login_events,
    list_users,
    revoke_staff_invite,
    set_client_branding_ban,
    set_site_branding_snapshot,
    unblock_client_access,
    update_pricing_catalog,
    update_super_admin_credentials,
    update_user_permissions,
)
from security import rate_limit_request, sanitize_text

logger = logging.getLogger(__name__)


class SuperAdminAccessPayload(BaseModel):
    action: str = "approve"
    plan_code: str = "starter"
    duration_months: int = 1
    note: str | None = None


class SuperAdminCredentialPayload(BaseModel):
    email: str | None = None
    name: str | None = None
    password: str | None = None


class PricingCatalogPayload(BaseModel):
    plans: list[dict[str, Any]]
    feature_rows: list[dict[str, Any]]
    global_discounts: dict[str, Any] | None = None


class SuperAdminBrandingBanPayload(BaseModel):
    is_branding_banned: bool


class InviteStaffPayload(BaseModel):
    email: str
    role: str = "staff"


class AcceptStaffInvitePayload(BaseModel):
    invite_token: str
    name: str
    password: str


class StaffPermissionsPayload(BaseModel):
    permissions: dict[str, Any]


class SuperAdminOverridePayload(BaseModel):
    plan_code: str | None = None
    current_period_end: str | None = None
    custom_limits: dict[str, Any] | None = None
    assigned_discount: dict[str, Any] | None = None
    is_manual_override: bool = True


class SuperAdminSubscriptionPayload(BaseModel):
    plan_code: str = "scale"
    duration_months: int = 1
    lifetime: bool = False
    complimentary: bool = False
    reset_usage: bool = True


def build_admin_router(
    *,
    invalidate_client_read_caches: Callable[..., Any],
    require_workspace_owner: Callable[[dict[str, Any]], None],
    ensure_client_access: Callable[..., Any],
    check_plan_entitlement: Callable[..., Any],
    create_settings_audit_entry: Callable[..., Any],
    serialize_staff_invite: Callable[[dict[str, Any]], dict[str, Any]],
    upload_secure_image: Callable[..., Any],
) -> APIRouter:
    router = APIRouter()

    @router.post("/api/super-admin/login", response_model=SuperAdminTokenResponse, dependencies=[Depends(rate_limit_request)])
    async def super_admin_login(payload: SuperAdminLoginPayload) -> dict[str, str]:
        return await login_super_admin(payload)

    @router.get("/api/super-admin/me", dependencies=[Depends(rate_limit_request)])
    async def super_admin_me(current_admin: dict = Depends(get_current_super_admin)) -> dict:
        return {
            "id": current_admin["id"],
            "email": sanitize_text(current_admin.get("email"), max_length=255),
            "name": sanitize_text(current_admin.get("name"), max_length=120),
        }

    @router.get("/api/super-admin/clients", dependencies=[Depends(rate_limit_request)])
    async def super_admin_clients(current_admin: dict = Depends(get_current_super_admin)) -> dict:
        _ = current_admin
        return {"items": await list_all_client_accounts()}

    @router.get("/api/super-admin/pricing-catalog", dependencies=[Depends(rate_limit_request)])
    async def super_admin_pricing_catalog(current_admin: dict = Depends(get_current_super_admin)) -> dict:
        _ = current_admin
        return {"item": await get_pricing_catalog()}

    @router.get("/api/super-admin/site-branding", dependencies=[Depends(rate_limit_request)])
    async def super_admin_site_branding(current_admin: dict = Depends(get_current_super_admin)) -> dict:
        _ = current_admin
        return {"item": await get_site_branding_snapshot()}

    @router.put("/api/super-admin/site-branding", dependencies=[Depends(rate_limit_request)])
    async def super_admin_update_site_branding(
        display_name: str = Form(default=""),
        clear_logo: bool = Form(default=False),
        clear_favicon: bool = Form(default=False),
        site_logo: UploadFile | None = File(default=None),
        site_favicon: UploadFile | None = File(default=None),
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        _ = current_admin
        current = await get_site_branding_snapshot()
        next_logo = sanitize_text(current.get("logo_image_url"), max_length=1000) or None
        next_favicon = sanitize_text(current.get("favicon_image_url"), max_length=1000) or None
        if clear_logo:
            next_logo = None
        elif site_logo is not None:
            next_logo = await upload_secure_image(site_logo, "global-site", "site-branding")
        if clear_favicon:
            next_favicon = None
        elif site_favicon is not None:
            next_favicon = await upload_secure_image(site_favicon, "global-site", "site-branding")
        updated = await set_site_branding_snapshot(
            display_name=sanitize_text(display_name, max_length=120) or "",
            logo_image_url=next_logo,
            favicon_image_url=next_favicon,
        )
        try:
            clients = await list_all_client_accounts()
            for item in clients:
                safe_client_id = sanitize_text(item.get("client_id"), max_length=100) or ""
                if not safe_client_id:
                    continue
                await invalidate_client_read_caches(
                    safe_client_id,
                    phone_number=sanitize_text(item.get("phone_number"), max_length=40) or None,
                    include_widget=True,
                )
        except Exception:
            pass
        return {"item": updated}

    @router.post("/api/super-admin/clients/{client_id}/access", dependencies=[Depends(rate_limit_request)])
    async def super_admin_manage_access(
        client_id: str,
        payload: SuperAdminAccessPayload,
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        _ = current_admin
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        action = (payload.action or "approve").strip().lower()
        if action == "block":
            billing = await block_client_access(client_id, payload.note)
        elif action == "unblock":
            billing = await unblock_client_access(client_id)
        else:
            safe_duration = min(max(payload.duration_months, 1), 12)
            billing = await activate_paid_plan(client_id, payload.plan_code, safe_duration)
        await invalidate_client_read_caches(client_id, phone_number=client.get("phone_number"), include_widget=True)
        return {"client_id": client_id, "billing": billing}

    @router.put("/api/super-admin/clients/{client_id}/branding-ban", dependencies=[Depends(rate_limit_request)])
    async def super_admin_toggle_branding_ban(
        client_id: str,
        payload: SuperAdminBrandingBanPayload,
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        _ = current_admin
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        billing = await set_client_branding_ban(client_id, payload.is_branding_banned)
        await invalidate_client_read_caches(client_id, phone_number=client.get("phone_number"), include_widget=True)
        return {
            "client_id": client_id,
            "is_branding_banned": bool(billing.get("is_branding_banned")),
            "billing": billing,
        }

    @router.put("/api/super-admin/clients/{client_id}/overrides", dependencies=[Depends(rate_limit_request)])
    async def super_admin_update_overrides(
        client_id: str,
        payload: SuperAdminOverridePayload,
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        _ = current_admin
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        billing = await apply_client_billing_overrides(
            client_id,
            plan_code=payload.plan_code,
            current_period_end=payload.current_period_end,
            custom_limits=payload.custom_limits,
            assigned_discount=payload.assigned_discount,
            is_manual_override=payload.is_manual_override,
        )
        await invalidate_client_read_caches(client_id, phone_number=client.get("phone_number"), include_widget=True)
        return {"client_id": client_id, "billing": billing}

    @router.put("/api/super-admin/clients/{client_id}/subscription", dependencies=[Depends(rate_limit_request)])
    async def super_admin_update_subscription(
        client_id: str,
        payload: SuperAdminSubscriptionPayload,
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        _ = current_admin
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        billing = await grant_manual_subscription_override(
            client_id,
            plan_code=payload.plan_code,
            duration_months=payload.duration_months,
            lifetime=payload.lifetime,
            complimentary=payload.complimentary,
            reset_usage=payload.reset_usage,
        )
        await invalidate_client_read_caches(client_id, phone_number=client.get("phone_number"), include_widget=True)
        return {"client_id": client_id, "billing": billing}

    @router.get("/api/super-admin/clients/{client_id}/staff", dependencies=[Depends(rate_limit_request)])
    async def super_admin_client_staff(
        client_id: str,
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        _ = current_admin
        try:
            users = await list_users(client_id)
        except Exception:
            logger.exception("super_admin_client_staff users lookup failed", extra={"client_id": client_id})
            users = []
        try:
            history = await list_staff_login_events(client_id, limit=100)
        except Exception:
            logger.exception("super_admin_client_staff login history lookup failed", extra={"client_id": client_id})
            history = []
        return {
            "items": [
                {
                    "id": sanitize_text(user.get("id"), max_length=100) or "",
                    "name": sanitize_text(user.get("name"), max_length=120) or "",
                    "email": sanitize_text(user.get("email"), max_length=255) or "",
                    "permissions": get_staff_permissions(user.get("permissions")),
                    "last_login_at": sanitize_text(user.get("last_login_at"), max_length=80) or None,
                    "created_at": sanitize_text(user.get("created_at"), max_length=80) or None,
                }
                for user in users
                if (sanitize_text(user.get("role"), max_length=30) or "").lower() == "staff"
            ],
            "history": history,
        }

    @router.put("/api/super-admin/account", dependencies=[Depends(rate_limit_request)])
    async def super_admin_update_account(
        payload: SuperAdminCredentialPayload,
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        updated = await update_super_admin_credentials(
            current_admin["id"],
            email=payload.email,
            name=payload.name,
            password=payload.password,
        )
        if not updated:
            raise HTTPException(status_code=404, detail="Super admin account not found.")
        return {
            "id": updated["id"],
            "email": sanitize_text(updated.get("email"), max_length=255),
            "name": sanitize_text(updated.get("name"), max_length=120),
        }

    @router.put("/api/super-admin/pricing-catalog", dependencies=[Depends(rate_limit_request)])
    async def super_admin_update_pricing_catalog(
        payload: PricingCatalogPayload,
        current_admin: dict = Depends(get_current_super_admin),
    ) -> dict:
        updated = await update_pricing_catalog(
            {
                "plans": payload.plans,
                "feature_rows": payload.feature_rows,
                "global_discounts": payload.global_discounts or {},
            },
            updated_by=sanitize_text(current_admin.get("email"), max_length=120) or sanitize_text(current_admin.get("id"), max_length=120),
        )
        return {"item": updated}

    @router.post("/api/v1/client/invite-staff", dependencies=[Depends(rate_limit_request)])
    async def invite_staff_member(
        payload: InviteStaffPayload,
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        require_workspace_owner(current_client)
        billing = await ensure_client_access(current_client)
        current_seats = await count_team_seats_in_use(current_client["client_id"])
        await check_plan_entitlement(
            current_client["client_id"],
            "staff.invite",
            billing=billing,
            current_count=current_seats,
        )
        safe_email = _validate_email(payload.email)
        owner_email = (sanitize_text(current_client.get("email"), max_length=255) or "").strip().lower()
        if safe_email == owner_email:
            raise HTTPException(status_code=400, detail="Owner email is already using the primary seat.")
        try:
            invite = await create_staff_invite(
                current_client["client_id"],
                invited_by_user_id=current_client["client_id"],
                email=safe_email,
                role=sanitize_text(payload.role, max_length=30) or "staff",
            )
        except Exception as exc:
            message = str(exc).lower()
            if "unique" in message or "constraint" in message:
                raise HTTPException(status_code=409, detail="This email already has an active staff invite.") from exc
            raise
        await create_settings_audit_entry(current_client, "settings.staff.invited", f"Invited staff member: {safe_email}")
        return {
            "item": serialize_staff_invite(invite or {}),
            "seat_limit": get_plan_team_seat_limit(billing.get("plan_code")),
            "seats_used": current_seats + 1,
        }

    @router.delete("/api/v1/client/invites/{invite_id}", dependencies=[Depends(rate_limit_request)])
    async def revoke_staff_invite_route(
        invite_id: str,
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        require_workspace_owner(current_client)
        await ensure_client_access(current_client)
        existing_invite = await get_staff_invite_by_id(current_client["client_id"], invite_id)
        if not existing_invite:
            raise HTTPException(status_code=404, detail="Invite not found.")
        updated_invite = await revoke_staff_invite(current_client["client_id"], invite_id)
        if not updated_invite:
            raise HTTPException(status_code=409, detail="Only pending invites can be revoked.")
        await create_settings_audit_entry(
            current_client,
            "settings.staff.invite_revoked",
            f"Revoked staff invite: {sanitize_text(updated_invite.get('email'), max_length=255) or invite_id}",
        )
        return {"item": serialize_staff_invite(updated_invite)}

    @router.get("/api/v1/client/invites", dependencies=[Depends(rate_limit_request)])
    async def list_staff_invite_items(current_client: dict = Depends(get_current_client)) -> dict:
        require_workspace_owner(current_client)
        await ensure_client_access(current_client)
        items = await list_staff_invites(current_client["client_id"])
        return {"items": [serialize_staff_invite(item) for item in items]}

    @router.get("/api/v1/client/staff", dependencies=[Depends(rate_limit_request)])
    async def list_staff_members(current_client: dict = Depends(get_current_client)) -> dict:
        require_workspace_owner(current_client)
        await ensure_client_access(current_client)
        client_id = sanitize_text(current_client.get("client_id"), max_length=100) or ""
        try:
            users = await list_users(client_id)
        except Exception:
            logger.exception("list_staff_members users lookup failed", extra={"client_id": client_id})
            users = []
        items = [
            {
                "id": sanitize_text(user.get("id"), max_length=100) or "",
                "name": sanitize_text(user.get("name"), max_length=120) or "",
                "email": sanitize_text(user.get("email"), max_length=255) or "",
                "role": sanitize_text(user.get("role"), max_length=30) or "staff",
                "permissions": get_staff_permissions(user.get("permissions")),
                "last_login_at": sanitize_text(user.get("last_login_at"), max_length=80) or None,
                "created_at": sanitize_text(user.get("created_at"), max_length=80) or None,
            }
            for user in users
            if (sanitize_text(user.get("role"), max_length=30) or "").lower() == "staff"
        ]
        try:
            history = await list_staff_login_events(client_id, limit=50)
        except Exception:
            logger.exception("list_staff_members login history lookup failed", extra={"client_id": client_id})
            history = []
        return {"items": items, "history": history}

    @router.put("/api/v1/client/staff/{user_id}/permissions", dependencies=[Depends(rate_limit_request)])
    async def update_staff_member_permissions(
        user_id: str,
        payload: StaffPermissionsPayload,
        current_client: dict = Depends(get_current_client),
    ) -> dict:
        require_workspace_owner(current_client)
        await ensure_client_access(current_client)
        users = await list_users(current_client["client_id"])
        target = next((item for item in users if sanitize_text(item.get("id"), max_length=100) == user_id), None)
        if not target or (sanitize_text(target.get("role"), max_length=30) or "").lower() != "staff":
            raise HTTPException(status_code=404, detail="Staff member not found.")
        updated = await update_user_permissions(user_id, payload.permissions)
        await create_settings_audit_entry(
            current_client,
            "settings.staff.permissions_updated",
            f"Updated permissions for staff: {sanitize_text(target.get('email'), max_length=255) or user_id}",
        )
        return {
            "item": {
                "id": sanitize_text((updated or {}).get("id"), max_length=100) or "",
                "permissions": get_staff_permissions((updated or {}).get("permissions")),
                "last_login_at": sanitize_text((updated or {}).get("last_login_at"), max_length=80) or None,
            }
        }

    @router.post("/api/v1/client/accept-invite", dependencies=[Depends(rate_limit_request)])
    async def accept_staff_invite_route(payload: AcceptStaffInvitePayload) -> dict:
        return await accept_staff_invite_token(
            invite_token=sanitize_text(payload.invite_token, max_length=255) or "",
            name=payload.name,
            password=payload.password,
        )

    return router
