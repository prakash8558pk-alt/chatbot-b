def cache_key_live_chat_sessions(client_id: str) -> str:
    return f"live-chat:sessions:{client_id}"


def cache_key_live_chat_online_staff(client_id: str) -> str:
    return f"live-chat:online-staff:{client_id}"


def cache_key_live_chat_session_summary(client_id: str, session_id: str) -> str:
    return f"live-chat:session-summary:{client_id}:{session_id}"


def cache_key_client_deepsight_overview(client_id: str) -> str:
    return f"deepsight:overview:{client_id}"


def cache_key_client_me(client_id: str) -> str:
    return f"client:me:{client_id}"


def cache_key_client_leads(client_id: str) -> str:
    return f"client:leads:{client_id}"


def cache_key_client_analytics(client_id: str) -> str:
    return f"client:analytics:{client_id}"


def cache_key_client_dashboard(client_id: str) -> str:
    return f"client:dashboard:{client_id}"


def cache_key_widget_config(client_id: str) -> str:
    return f"widget:config:{client_id}"


def cache_key_knowledge_chunks(client_id: str, page: int, per_page: int) -> str:
    return f"knowledge:chunks:{client_id}:{page}:{per_page}"


def cache_key_manual_knowledge(client_id: str, page: int, per_page: int) -> str:
    return f"knowledge:manual:{client_id}:{page}:{per_page}"


def cache_key_internal_sops(client_id: str, page: int, per_page: int) -> str:
    return f"knowledge:internal-sops:{client_id}:{page}:{per_page}"


def cache_key_knowledge_jobs(client_id: str) -> str:
    return f"knowledge:jobs:{client_id}"


def cache_key_knowledge_overview(client_id: str) -> str:
    return f"knowledge:overview:{client_id}"

