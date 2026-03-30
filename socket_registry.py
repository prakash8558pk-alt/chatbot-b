from __future__ import annotations

from collections import defaultdict
from typing import Any

from fastapi import WebSocket


class SocketRegistry:
    def __init__(self) -> None:
        self._visitor_connections: dict[str, WebSocket] = {}
        self._visitor_clients: dict[str, str] = {}
        self._admin_connections: dict[str, set[WebSocket]] = defaultdict(set)
        self._admin_socket_meta: dict[WebSocket, dict[str, str]] = {}
        self._staff_connections: dict[str, set[WebSocket]] = defaultdict(set)

    def register_visitor(self, session_id: str, client_id: str, socket: WebSocket) -> None:
        self._visitor_connections[session_id] = socket
        self._visitor_clients[session_id] = client_id

    def unregister_visitor(self, session_id: str) -> WebSocket | None:
        self._visitor_clients.pop(session_id, None)
        return self._visitor_connections.pop(session_id, None)

    def get_visitor_socket(self, session_id: str) -> WebSocket | None:
        return self._visitor_connections.get(session_id)

    def get_visitor_client_id(self, session_id: str) -> str | None:
        return self._visitor_clients.get(session_id)

    def register_admin(self, client_id: str, socket: WebSocket, meta: dict[str, str]) -> None:
        self._admin_connections[client_id].add(socket)
        self._admin_socket_meta[socket] = meta

    def unregister_admin(self, client_id: str, socket: WebSocket) -> dict[str, str]:
        self._admin_connections[client_id].discard(socket)
        return self._admin_socket_meta.pop(socket, {})

    def iter_admin_sockets(self, client_id: str) -> list[WebSocket]:
        return list(self._admin_connections.get(client_id, set()))

    def get_admin_meta(self, socket: WebSocket) -> dict[str, str]:
        return self._admin_socket_meta.get(socket, {})

    def register_staff_socket(self, staff_key: str, socket: WebSocket) -> None:
        self._staff_connections[staff_key].add(socket)

    def unregister_staff_socket(self, staff_key: str, socket: WebSocket) -> None:
        self._staff_connections[staff_key].discard(socket)

    def iter_staff_sockets(self, staff_key: str) -> list[WebSocket]:
        return list(self._staff_connections.get(staff_key, set()))

    def drop_socket(self, socket: WebSocket) -> None:
        self._admin_socket_meta.pop(socket, None)
        for sockets in self._admin_connections.values():
            sockets.discard(socket)
        for sockets in self._staff_connections.values():
            sockets.discard(socket)
        stale_visitor = [session_id for session_id, item in self._visitor_connections.items() if item is socket]
        for session_id in stale_visitor:
            self.unregister_visitor(session_id)

    def has_admin_connections(self, client_id: str) -> bool:
        return bool(self._admin_connections.get(client_id))

    def stats(self) -> dict[str, Any]:
        admin_connections = sum(len(sockets) for sockets in self._admin_connections.values())
        staff_connections = sum(len(sockets) for sockets in self._staff_connections.values())
        visitor_connections = len(self._visitor_connections)
        return {
            "visitors": visitor_connections,
            "admins": admin_connections,
            "staff": staff_connections,
            "total": admin_connections + visitor_connections,
        }
