from fastapi import APIRouter

from routes.business_profile_router import build_business_profile_router
from routes.settings_health_profile_router import build_settings_health_profile_router
from routes.settings_integrations_widget_router import build_settings_integrations_widget_router
from routes.settings_persona_router import build_settings_persona_router
from routes.settings_whatsapp_router import build_settings_whatsapp_router


def build_settings_router(**deps):
    router = APIRouter()

    router.include_router(
        build_settings_health_profile_router(
            get_current_admin=deps["get_current_admin"],
            rate_limit_request=deps["rate_limit_request"],
            ensure_admin_access=deps["ensure_admin_access"],
            startup_ready=deps["startup_ready"],
            get_startup_error=deps["get_startup_error"],
            chat_memory_redis=deps["chat_memory_redis"],
            get_realtime_mode=deps["get_realtime_mode"],
            scheduler=deps["scheduler"],
            get_crm_delivery_stats=deps["get_crm_delivery_stats"],
            get_knowledge_sync_stats=deps["get_knowledge_sync_stats"],
            get_whatsapp_account=deps["get_whatsapp_account"],
            validate_admin_text=deps["validate_admin_text"],
            SettingsPayload=deps["SettingsPayload"],
            AccountSettingsPayload=deps["AccountSettingsPayload"],
            ensure_revision_match=deps["ensure_revision_match"],
            client_settings_revision=deps["client_settings_revision"],
            update_client_profile=deps["update_client_profile"],
            invalidate_client_read_caches=deps["invalidate_client_read_caches"],
            create_settings_audit_entry=deps["create_settings_audit_entry"],
            serialize_admin_profile=deps["serialize_admin_profile"],
            cache_key_client_me=deps["cache_key_client_me"],
            get_or_set_json_cache_distributed=deps["get_or_set_json_cache_distributed"],
            apply_admin_account_settings=deps["apply_admin_account_settings"],
            revoke_admin_auth_access=deps.get("revoke_admin_auth_access") or deps["revoke_client_auth_access"],
        )
    )
    router.include_router(
        build_settings_persona_router(
            get_current_admin=deps["get_current_admin"],
            rate_limit_request=deps["rate_limit_request"],
            PersonaPayload=deps["PersonaPayload"],
            PersonaGeneratePayload=deps["PersonaGeneratePayload"],
            PersonaPreviewPayload=deps["PersonaPreviewPayload"],
            update_persona_settings=deps["update_persona_settings"],
            validate_admin_text=deps["validate_admin_text"],
            set_cache_value=deps["set_cache_value"],
            delete_cache_value=deps["delete_cache_value"],
            cache_ttl_seconds=deps["cache_ttl_seconds"],
            invalidate_client_read_caches=deps["invalidate_client_read_caches"],
            serialize_admin_profile=deps["serialize_admin_profile"],
            rate_limit_persona_generation_request=deps["rate_limit_persona_generation_request"],
            generate_persona_blueprint_from_website=deps["generate_persona_blueprint_from_website"],
            generate_persona_preview=deps["generate_persona_preview"],
        )
    )
    router.include_router(
        build_settings_integrations_widget_router(
            get_current_admin=deps["get_current_admin"],
            rate_limit_request=deps["rate_limit_request"],
            ensure_admin_access=deps["ensure_admin_access"],
            IntegrationPayload=deps["IntegrationPayload"],
            WidgetSettingsPayload=deps["WidgetSettingsPayload"],
            check_plan_entitlement=deps["check_plan_entitlement"],
            ensure_revision_match=deps["ensure_revision_match"],
            client_settings_revision=deps["client_settings_revision"],
            update_integrations=deps["update_integrations"],
            ensure_safe_outbound_webhook_url=deps["ensure_safe_outbound_webhook_url"],
            normalize_domain=deps["normalize_domain"],
            invalidate_client_read_caches=deps["invalidate_client_read_caches"],
            create_settings_audit_entry=deps["create_settings_audit_entry"],
            serialize_admin_profile=deps["serialize_admin_profile"],
            get_widget_preferences=deps["get_widget_preferences"],
            widget_settings_revision=deps["widget_settings_revision"],
            update_widget_settings=deps["update_widget_settings"],
            validate_admin_text=deps["validate_admin_text"],
        )
    )
    router.include_router(
        build_settings_whatsapp_router(
            get_current_admin=deps["get_current_admin"],
            rate_limit_request=deps["rate_limit_request"],
            slowapi_limiter=deps["slowapi_limiter"],
            get_business_profile=deps["get_business_profile"],
            validate_admin_text=deps["validate_admin_text"],
            invalidate_client_read_caches=deps["invalidate_client_read_caches"],
        )
    )
    router.include_router(
        build_business_profile_router(
            get_current_admin=deps["get_current_admin"],
            rate_limit_request=deps["rate_limit_request"],
            ensure_admin_access=deps["ensure_admin_access"],
            business_profile_owner_user_id=deps["business_profile_owner_user_id"],
            get_business_profile=deps["get_business_profile"],
            build_business_profile_response=deps["build_business_profile_response"],
            resolve_client_branding=deps.get("resolve_admin_branding") or deps["resolve_client_branding"],
            list_business_profile_assets=deps["list_business_profile_assets"],
            count_business_profile_assets=deps["count_business_profile_assets"],
            serialize_business_profile_asset=deps["serialize_business_profile_asset"],
            require_admin_panel_access=deps["require_admin_panel_access"],
            rate_limit_business_profile_image_upload=deps["rate_limit_business_profile_image_upload"],
            upload_secure_image=deps["upload_secure_image"],
            check_plan_entitlement=deps["check_plan_entitlement"],
            sanitize_business_profile_text=deps["sanitize_business_profile_text"],
            sanitize_brand_display_name=deps["sanitize_brand_display_name"],
            create_business_profile_history=deps["create_business_profile_history"],
            upsert_business_profile=deps["upsert_business_profile"],
            invalidate_client_read_caches=deps["invalidate_client_read_caches"],
            trigger_business_profile_refresh=deps["trigger_business_profile_refresh"],
            create_settings_audit_entry=deps["create_settings_audit_entry"],
            enforce_business_profile_asset_quota=deps["enforce_business_profile_asset_quota"],
            upload_business_profile_asset=deps["upload_business_profile_asset"],
            create_business_profile_asset=deps["create_business_profile_asset"],
            extract_knowledge_file=deps["extract_knowledge_file"],
            get_business_profile_asset=deps["get_business_profile_asset"],
            delete_cloudinary_asset=deps["delete_cloudinary_asset"],
            delete_business_profile_asset=deps["delete_business_profile_asset"],
        )
    )
    return router
