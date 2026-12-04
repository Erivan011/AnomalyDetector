"""Unit tests for WebSocketHub."""


from unittest.mock import AsyncMock, MagicMock

import pytest

from anomaly_detector.infrastructure.ws import WebSocketHub


class TestWebSocketHub:
    """Tests for WebSocketHub broadcast functionality."""

    @pytest.mark.asyncio
    async def test_register_adds_client(self):
        hub = WebSocketHub()
        ws = MagicMock()
        ws.send_json = AsyncMock()

        await hub.register(ws)
        assert len(hub) == 1
        assert ws in hub._clients

    @pytest.mark.asyncio
    async def test_unregister_removes_client(self):
        hub = WebSocketHub()
        ws = MagicMock()
        ws.send_json = AsyncMock()

        await hub.register(ws)
        assert len(hub) == 1

        await hub.unregister(ws)
        assert len(hub) == 0
        assert ws not in hub._clients

    @pytest.mark.asyncio
    async def test_broadcast_sends_to_all_clients(self):
        hub = WebSocketHub()
        ws1 = MagicMock()
        ws1.send_json = AsyncMock()
        ws2 = MagicMock()
        ws2.send_json = AsyncMock()

        await hub.register(ws1)
        await hub.register(ws2)

        message = {"type": "anomaly", "series_id": "TESTFX"}
        await hub.broadcast(message)

        ws1.send_json.assert_awaited_once_with(message)
        ws2.send_json.assert_awaited_once_with(message)

    @pytest.mark.asyncio
    async def test_broadcast_removes_failing_clients(self):
        hub = WebSocketHub()
        ws1 = MagicMock()
        ws1.send_json = AsyncMock()
        ws2 = MagicMock()
        ws2.send_json = AsyncMock(side_effect=Exception("Connection lost"))

        await hub.register(ws1)
        await hub.register(ws2)

        message = {"type": "anomaly", "series_id": "TESTFX"}
        await hub.broadcast(message)

        # ws1 should be called (succeeded)
        ws1.send_json.assert_awaited_once()
        # ws2 should fail but removal happens
        assert len(hub) == 1
        assert ws1 in hub._clients

    @pytest.mark.asyncio
    async def test_broadcast_handles_empty_client_list(self):
        hub = WebSocketHub()
        message = {"type": "anomaly", "series_id": "TESTFX"}

        # Should not raise
        await hub.broadcast(message)

    def test_len_returns_client_count(self):
        hub = WebSocketHub()
        assert len(hub) == 0

        ws = MagicMock()
        ws.send_json = AsyncMock()
        # Add directly to the set
        hub._clients.add(ws)
        assert len(hub) == 1
