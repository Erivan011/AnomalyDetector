"""FastAPI application (REST + WebSocket) with dependency injection."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from datetime import UTC
from typing import Any

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, field_validator

from anomaly_detector.application.ports import AnomalyEvent, TickEvent
from anomaly_detector.application.serialization import tick_from_payload
from anomaly_detector.application.use_cases import (
    HealthCheck,
    IngestBatch,
    IngestTick,
    QueryAnomalies,
    QuerySeries,
)
from anomaly_detector.infrastructure.config import Settings
from anomaly_detector.infrastructure.fakes import (
    FakeAnomalyRepository,
    FakeSeriesStateStore,
    FakeTickBroker,
)
from anomaly_detector.infrastructure.redis_broker import RedisSeriesStateStore, RedisStreamBroker
from anomaly_detector.infrastructure.timescale_repo import TimescaleAnomalyRepository
from anomaly_detector.infrastructure.ws import WebSocketHub

logger = logging.getLogger(__name__)

MODEL_VERSION = "0.1.0"


# ---------------------------------------------------------------- API DTOs


class TickIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    series_id: str
    ts: str  # ISO 8601 string, validated
    value: float
    source: str | None = None

    @field_validator("ts")
    @classmethod
    def validate_ts(cls, v: str) -> str:
        from datetime import datetime

        datetime.fromisoformat(v.replace("Z", "+00:00"))
        return v


class TickBatchIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ticks: list[TickIn]


class AnomalyOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    series_id: str
    ts: str
    value: float
    score: float
    severity: str
    detectors: list[str]
    stats: dict[str, Any]
    model_version: str


class SeriesOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    series_id: str
    last_value: float
    last_ts: str


class HealthOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: str
    redis: bool
    db: bool


# ---------------------------------------------------------------- Helpers


def parse_api_ts(ts_str: str) -> Any:
    """Parse ISO 8601 string to datetime for internal use."""
    from datetime import datetime

    dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def to_iso_utc(dt: Any) -> str:
    if isinstance(dt, str):
        dt = parse_api_ts(dt)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def tick_to_payload_data(tick: TickEvent) -> dict[str, Any]:
    """Convert TickEvent to payload dict for Redis storage."""
    payload: dict[str, Any] = {
        "series_id": tick.series_id,
        "ts": to_iso_utc(tick.ts),
        "value": float(tick.value),
    }
    if tick.source is not None:
        payload["source"] = tick.source
    return payload


def anomaly_to_api_dict(a: AnomalyEvent) -> dict[str, Any]:
    return {
        "series_id": a.series_id,
        "ts": to_iso_utc(a.ts),
        "value": float(a.value),
        "score": float(a.score),
        "severity": a.severity,
        "detectors": list(a.detectors),
        "stats": dict(a.stats),
        "model_version": a.model_version,
    }


# ---------------------------------------------------------------- FastAPI factory


def create_app(
    settings: Settings | None = None,
    *,
    broker: RedisStreamBroker | FakeTickBroker | None = None,
    repo: TimescaleAnomalyRepository | FakeAnomalyRepository | None = None,
    series_store: RedisSeriesStateStore | FakeSeriesStateStore | None = None,
    hub: WebSocketHub | None = None,
) -> FastAPI:
    settings = settings or Settings()
    hub = hub or WebSocketHub()

    async def get_broker() -> RedisStreamBroker | FakeTickBroker:
        if broker is not None:
            return broker
        return RedisStreamBroker(settings.redis_url)

    async def get_repo() -> TimescaleAnomalyRepository | FakeAnomalyRepository:
        if repo is not None:
            return repo
        return TimescaleAnomalyRepository(settings.timescale_dsn)

    async def get_series_store() -> RedisSeriesStateStore | FakeSeriesStateStore:
        if series_store is not None:
            return series_store
        return RedisSeriesStateStore(RedisStreamBroker(settings.redis_url).client)

    async def get_hub() -> WebSocketHub:
        return hub

    app = FastAPI(
        title="AnomalyDetector",
        version=MODEL_VERSION,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,  # Disable OpenAPI to avoid telemetry issues
    )

    # Store state for lifespan-less apps (testing)
    app.state.broker = broker  # type: ignore[attr-defined]
    app.state.repo = repo  # type: ignore[attr-defined]
    app.state.series_store = series_store  # type: ignore[attr-defined]
    app.state.hub = hub
    app.state.settings = settings

    # ---------------------------------------------------------------- Routes

    @app.post("/api/v1/ticks", status_code=202)
    async def post_tick(
        tick: TickIn,
        broker_dep: RedisStreamBroker | None = None,
    ) -> dict[str, bool]:
        if broker_dep is None:
            broker_dep = await get_broker()
        ts = parse_api_ts(tick.ts)
        tick_event = tick_from_payload(
            tick_to_payload_data(
                TickEvent(
                    series_id=tick.series_id,
                    ts=ts,
                    value=tick.value,
                    source=tick.source,
                )
            )
        )
        ingest = IngestTick(broker_dep)
        await ingest.execute(tick_event)
        return {"queued": True}

    @app.post("/api/v1/ticks/batch", status_code=202)
    async def post_batch(
        batch: TickBatchIn,
        broker_dep: RedisStreamBroker | None = None,
    ) -> dict[str, int]:
        if broker_dep is None:
            broker_dep = await get_broker()
        events = [
            tick_from_payload(
                tick_to_payload_data(
                    TickEvent(
                        series_id=t.series_id,
                        ts=parse_api_ts(t.ts),
                        value=t.value,
                        source=t.source,
                    )
                )
            )
            for t in batch.ticks
        ]

        ingest = IngestBatch(broker_dep)
        n = await ingest.execute(events)
        return {"queued": n}

    @app.get("/api/v1/series", response_model=list[SeriesOut])
    async def list_series(
        store_dep: RedisSeriesStateStore | None = None,
    ) -> list[SeriesOut]:
        if store_dep is None:
            store_dep = await get_series_store()
        q = QuerySeries(store_dep)
        snapshots = await q.execute()
        return [
            SeriesOut(series_id=s.series_id, last_value=s.last_value, last_ts=to_iso_utc(s.last_ts))
            for s in snapshots
        ]

    @app.get("/api/v1/anomalies", response_model=list[AnomalyOut])
    async def list_anomalies(
        series_id: str | None = Query(default=None, description="Filter by series"),
        limit: int = Query(default=100, ge=1, le=10000),
        repo_dep: TimescaleAnomalyRepository | None = None,
    ) -> list[AnomalyOut]:
        if repo_dep is None:
            repo_dep = await get_repo()
        q = QueryAnomalies(repo_dep)
        items = await q.execute(series_id=series_id, limit=limit)
        return [AnomalyOut(**anomaly_to_api_dict(a)) for a in items]

    @app.get("/healthz", response_model=HealthOut)
    async def healthz(
        broker_dep: RedisStreamBroker | None = None,
        repo_dep: TimescaleAnomalyRepository | None = None,
    ) -> HealthOut:
        if broker_dep is None:
            broker_dep = await get_broker()
        if repo_dep is None:
            repo_dep = await get_repo()
        health = HealthCheck(broker_dep, repo_dep)
        return await health.execute()

    @app.websocket("/ws")
    async def websocket_endpoint(
        websocket: WebSocket, hub_dep: WebSocketHub | None = None
    ) -> None:
        if hub_dep is None:
            hub_dep = await get_hub()
        await websocket.accept()
        await hub_dep.register(websocket)
        try:
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            await hub_dep.unregister(websocket)

    # ---------------------------------------------------------------- Anomaly Bridge (for when not testing with fakes)

    if broker is None:

        @asynccontextmanager
        async def lifespan(app_instance: FastAPI):
            broker_obj = await get_broker()
            hub_obj = await get_hub()

            async def consume_events() -> None:
                async for anomaly in broker_obj.subscribe_anomalies():
                    api_event = {"type": "anomaly", **anomaly_to_api_dict(anomaly)}
                    await hub_obj.broadcast(api_event)

            task = asyncio.create_task(consume_events())
            try:
                yield
            finally:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        app = FastAPI(title="AnomalyDetector", version=MODEL_VERSION, lifespan=lifespan)

    return app


# Module-level app for ASGI (used by uvicorn)
app = create_app()
