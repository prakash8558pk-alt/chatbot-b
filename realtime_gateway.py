from socket_registry import SocketRegistry


SOCKET_REGISTRY = SocketRegistry()


def get_socket_registry() -> SocketRegistry:
    return SOCKET_REGISTRY
