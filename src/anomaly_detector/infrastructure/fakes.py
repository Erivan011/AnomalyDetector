"""In-memory fakes for unit testing (no Redis/DB required)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime

from anomaly_detector.application.ports import (
    AnomalyEvent,
    ReceivedTick,
    SeriesSnapshot,
    TickEvent,
)


class FakeTickBroker:
    """In-memory fake of TickBroker for unit testing."""

    def __init__(self) -> None:
        self.ticks: list[TickEvent] = []
        self.anomalies: list[AnomalyEvent] = []
        self.acked: list[str] = []
        self.groups: list[str] = []
        self.redis_ok: bool = True
        self.fail_publish: bool = False
        self._pending: list[TickEvent] = []
        self._anomaly_queue: asyncio.Queue[AnomalyEvent] = asyncio.Queue()
        self._consumer_name = "test-consumer"
        self._group_ensured: bool = False

    async def publish_tick(self, tick: TickEvent) -> None:
        self.ticks.append(tick)
        self._pending.append(tick)

    async def publish_anomaly(self, anomaly: AnomalyEvent) -> None:
        if self.fail_publish:
            raise RuntimeError("publish failed")
        self.anomalies.append(anomaly)
        await self._anomaly_queue.put(anomaly)

    async def ensure_consumer_group(self) -> None:
        self.groups.append("detectors")
        self._group_ensured = True

    @property
    def group_ensured(self) -> bool:
        return self._group_ensured

    def consume_ticks(self) -> AsyncIterator[ReceivedTick]:
        pending_snapshot = list(self._pending)

        async def _gen() -> AsyncIterator[ReceivedTick]:
            for i, tick in enumerate(pending_snapshot):
                yield ReceivedTick(tick=tick, delivery_tag=f"{i}-0")

        return _gen()

    async def ack(self, delivery_tag: str) -> None:
        self.acked.append(delivery_tag)

    def subscribe_anomalies(self) -> AsyncIterator[AnomalyEvent]:
        async def _gen() -> AsyncIterator[AnomalyEvent]:
            while True:
                event = await self._anomaly_queue.get()
                yield event

        return _gen()

    async def ping(self) -> bool:
        return self.redis_ok

    def aclose(self) -> None:
        pass

    @property
    def consumer_name(self) -> str:
        return self._consumer_name


class FakeAnomalyRepository:
    """In-memory fake of AnomalyRepository for unit testing."""

    def __init__(self) -> None:
        self.items: list[AnomalyEvent] = []
        self.db_ok: bool = True
        self.fail_insert: bool = False

    async def insert(self, anomaly: AnomalyEvent) -> None:
        if self.fail_insert:
            raise RuntimeError("insert failed")
        self.items.append(anomaly)

    async def list_recent(
        self, series_id: str | None = None, limit: int = 100
    ) -> list[AnomalyEvent]:
        filtered = [a for a in self.items if series_id is None or a.series_id == series_id]
        sorted_items = sorted(filtered, key=lambda a: a.ts, reverse=True)
        return sorted_items[:limit]

    async def ping(self) -> bool:
        return self.db_ok

    def aclose(self) -> None:
        pass


class FakeSeriesStateStore:
    """In-memory fake of SeriesStateStore for unit testing."""

    def __init__(self) -> None:
        self._state: dict[str, SeriesSnapshot] = {}

    async def record(self, series_id: str, ts: datetime, value: float) -> None:
        self._state[series_id] = SeriesSnapshot(series_id, value, ts)

    async def list_series(self) -> list[SeriesSnapshot]:
        return sorted(self._state.values(), key=lambda s: s.series_id)

    def aclose(self) -> None:
        pass
