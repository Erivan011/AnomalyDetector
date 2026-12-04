"""WebSocket hub for broadcasting anomalies to connected clients."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from starlette.websockets import WebSocket

logger = logging.getLogger(__name__)


class WebSocketHub:
    """Broadcast hub for pushing anomalies to WebSocket clients."""

    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()

    async def register(self, websocket: WebSocket) -> None:
        self._clients.add(websocket)
        logger.debug("client registered, total: %d", len(self._clients))

    async def unregister(self, websocket: WebSocket) -> None:
        self._clients.discard(websocket)
        logger.debug("client unregistered, total: %d", len(self._clients))

    def __len__(self) -> int:
        return len(self._clients)

    async def broadcast(self, message: dict) -> None:
        """Send a message to all connected clients."""
        clients_to_remove = []
        for ws in list(self._clients):
            try:
                await ws.send_json(message)
            except Exception as exc:
                logger.debug("failed to send to client: %s", exc)
                clients_to_remove.append(ws)
        for ws in clients_to_remove:
            self._clients.discard(ws)
            logger.debug("removed dead client")
