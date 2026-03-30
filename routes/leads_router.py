from fastapi import APIRouter

from routes.leads_management_router import build_leads_management_router
from routes.orders_router import build_orders_router
from routes.scheduled_tasks_router import build_scheduled_tasks_router


def build_leads_router(
    *,
    get_current_client,
    rate_limit_request,
    ensure_client_access,
    get_or_set_json_cache,
    cache_key_client_leads,
    read_cache_medium_ttl_seconds: int,
    load_client_leads,
    list_client_leads,
    build_leads_csv,
    sanitize_text,
    check_plan_entitlement,
    validate_admin_text,
    send_crm_lead,
    find_lead,
    list_activity_logs,
    update_lead_crm_fields,
    invalidate_client_read_caches,
    deserialize_visitor_journey,
    create_activity_log,
    list_scheduled_tasks,
    create_scheduled_task,
    broadcast_to_admins,
    complete_scheduled_task,
    get_business_profile,
    build_quote_pdf,
    get_client_by_id,
    get_order_by_id,
    build_order_pdf,
    ActivityLogPayload,
    LeadCrmUpdatePayload,
    ScheduledTaskPayload,
):
    router = APIRouter()
    router.include_router(
        build_leads_management_router(
            get_current_client=get_current_client,
            rate_limit_request=rate_limit_request,
            ensure_client_access=ensure_client_access,
            get_or_set_json_cache=get_or_set_json_cache,
            cache_key_client_leads=cache_key_client_leads,
            read_cache_medium_ttl_seconds=read_cache_medium_ttl_seconds,
            load_client_leads=load_client_leads,
            list_client_leads=list_client_leads,
            build_leads_csv=build_leads_csv,
            sanitize_text=sanitize_text,
            check_plan_entitlement=check_plan_entitlement,
            validate_admin_text=validate_admin_text,
            send_crm_lead=send_crm_lead,
            find_lead=find_lead,
            list_activity_logs=list_activity_logs,
            update_lead_crm_fields=update_lead_crm_fields,
            invalidate_client_read_caches=invalidate_client_read_caches,
            deserialize_visitor_journey=deserialize_visitor_journey,
            create_activity_log=create_activity_log,
            get_business_profile=get_business_profile,
            build_quote_pdf=build_quote_pdf,
            ActivityLogPayload=ActivityLogPayload,
            LeadCrmUpdatePayload=LeadCrmUpdatePayload,
        )
    )
    router.include_router(
        build_scheduled_tasks_router(
            get_current_client=get_current_client,
            rate_limit_request=rate_limit_request,
            validate_admin_text=validate_admin_text,
            list_scheduled_tasks=list_scheduled_tasks,
            list_client_leads=list_client_leads,
            find_lead=find_lead,
            create_scheduled_task=create_scheduled_task,
            broadcast_to_admins=broadcast_to_admins,
            complete_scheduled_task=complete_scheduled_task,
            ScheduledTaskPayload=ScheduledTaskPayload,
        )
    )
    router.include_router(
        build_orders_router(
            get_client_by_id=get_client_by_id,
            get_order_by_id=get_order_by_id,
            get_business_profile=get_business_profile,
            build_order_pdf=build_order_pdf,
        )
    )
    return router
