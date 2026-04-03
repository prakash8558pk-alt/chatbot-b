WHATSAPP_SERVICE_NAME = "trainingai-whatsapp-service"
WHATSAPP_SERVICE_VERSION = "v1"
WHATSAPP_CONTRACT_VERSION = "2026-04-02"

WHATSAPP_LEGACY_PATHS = {
    "status": "/api/whatsapp/status",
    "session_init": "/api/whatsapp/init",
    "session_disconnect": "/api/whatsapp/session",
    "qr": "/api/whatsapp/qr",
    "lead_alert": "/api/whatsapp/lead-alert",
    "manual_send": "/api/whatsapp/manual-send",
    "typing": "/api/whatsapp/typing",
}

WHATSAPP_STABLE_PATHS = {
    "health": "/v1/health",
    "meta": "/v1/meta",
    "status": "/v1/whatsapp/status",
    "session_init": "/v1/whatsapp/session/init",
    "session_disconnect": "/v1/whatsapp/session",
    "qr": "/v1/whatsapp/qr",
    "lead_alert": "/v1/whatsapp/lead-alert",
    "manual_send": "/v1/whatsapp/messages/send",
    "typing": "/v1/whatsapp/typing",
}

