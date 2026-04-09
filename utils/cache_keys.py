def cache_key_live_chat_sessions(admin_id: str) -> str:
    return f"live-chat:sessions:{admin_id}"


def cache_key_live_chat_online_staff(admin_id: str) -> str:
    return f"live-chat:online-staff:{admin_id}"


def cache_key_live_chat_session_summary(admin_id: str, session_id: str) -> str:
    return f"live-chat:session-summary:{admin_id}:{session_id}"


def cache_key_admin_me(admin_id: str) -> str:
    return f"admin:me:{admin_id}"


def cache_key_admin_leads(admin_id: str) -> str:
    return f"admin:leads:{admin_id}"


def cache_key_admin_analytics(admin_id: str) -> str:
    return f"admin:analytics:{admin_id}"


def cache_key_admin_dashboard(admin_id: str) -> str:
    return f"admin:dashboard:{admin_id}"


def cache_key_widget_config(admin_id: str) -> str:
    return f"widget:config:{admin_id}"


def cache_key_knowledge_chunks(admin_id: str, page: int, per_page: int) -> str:
    return f"knowledge:chunks:{admin_id}:{page}:{per_page}"


def cache_key_manual_knowledge(admin_id: str, page: int, per_page: int) -> str:
    return f"knowledge:manual:{admin_id}:{page}:{per_page}"


def cache_key_internal_sops(admin_id: str, page: int, per_page: int) -> str:
    return f"knowledge:internal-sops:{admin_id}:{page}:{per_page}"


def cache_key_knowledge_jobs(admin_id: str) -> str:
    return f"knowledge:jobs:{admin_id}"


def cache_key_knowledge_overview(admin_id: str) -> str:
    return f"knowledge:overview:{admin_id}"


def cache_key_client_me(client_id: str) -> str:
    return cache_key_admin_me(client_id)


def cache_key_client_leads(client_id: str) -> str:
    return cache_key_admin_leads(client_id)


def cache_key_client_analytics(client_id: str) -> str:
    return cache_key_admin_analytics(client_id)


def cache_key_client_dashboard(client_id: str) -> str:
    return cache_key_admin_dashboard(client_id)
