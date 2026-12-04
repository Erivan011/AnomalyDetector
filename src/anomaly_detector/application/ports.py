"""Ports (interfaces) for the application layer — hexagonal boundaries."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable


@dataclass(frozen=True)
class TickEvent:
    """A tick read from the stream or submitted via API."""

    series_id: str
    ts: datetime
    value: float
    source: str | None = None


@dataclass(frozen=True)
class AnomalyEvent:
    """An anomaly detected from a tick evaluation."""

    series_id: str
    ts: datetime
    value: float
    score: float
    severity: str  # "low", "medium", "high", "critical"
    detectors: tuple[str, ...]
    stats: Mapping[str, float]
    model_version: str


@dataclass(frozen=True)
class SeriesSnapshot:
    """The latest value and timestamp for a series."""

    series_id: str
    last_value: float
    last_ts: datetime


@dataclass
class ReceivedTick:
    """A tick received from the broker with its delivery tag for acknowledging."""

    tick: TickEvent
    delivery_tag: str


@runtime_checkable
class TickBroker(Protocol):
    """Port for publishing ticks and anomalies, and consuming from streams."""

    async def publish_tick(self, tick: TickEvent) -> None: ...
    async def publish_anomaly(self, anomaly: AnomalyEvent) -> None: ...
    async def ensure_consumer_group(self) -> None: ...
    def consume_ticks(self) -> AsyncIterator[ReceivedTick]: ...
    async def ack(self, delivery_tag: str) -> None: ...
    def subscribe_anomalies(self) -> AsyncIterator[AnomalyEvent]: ...
    async def ping(self) -> bool: ...

    @property
    def consumer_name(self) -> str: ...

    def aclose(self) -> None: ...


@runtime_checkable
class AnomalyRepository(Protocol):
    """Port for persisting and querying anomalies."""

    async def insert(self, anomaly: AnomalyEvent) -> None: ...
    async def list_recent(
        self, series_id: str | None = None, limit: int = 100
    ) -> list[AnomalyEvent]: ...
    async def ping(self) -> bool: ...

    def aclose(self) -> None: ...


@runtime_checkable
class SeriesStateStore(Protocol):
    """Port for tracking the latest state per series."""

    async def record(self, series_id: str, ts: datetime, value: float) -> None: ...
    async def list_series(self) -> list[SeriesSnapshot]: ...

    def aclose(self) -> None: ...
