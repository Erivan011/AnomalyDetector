"""Unit tests for application use cases (in-memory fakes, no Redis/DB)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from anomaly_detector.application.ports import AnomalyEvent, TickEvent
from anomaly_detector.application.use_cases import (
    MODEL_VERSION,
    EngineRegistry,
    HealthCheck,
    IngestBatch,
    IngestTick,
    ProcessTick,
    QueryAnomalies,
    QuerySeries,
    run_worker,
)
from anomaly_detector.domain.base import DetectorResult
from anomaly_detector.domain.engine import DetectionEngine
from anomaly_detector.infrastructure.fakes import (
    FakeAnomalyRepository,
    FakeSeriesStateStore,
    FakeTickBroker,
)

NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=UTC)


def make_tick(**overrides) -> TickEvent:
    data: dict = {
        "series_id": "BRLUSD",
        "ts": NOW,
        "value": 5.0,
        "source": "synthetic",
    }
    data.update(overrides)
    return TickEvent(**data)


def make_anomaly(series_id: str = "BRLUSD", score: float = 4.2, ts: datetime = NOW) -> AnomalyEvent:
    return AnomalyEvent(
        series_id=series_id,
        ts=ts,
        value=5.5,
        score=score,
        severity="high",
        detectors=("threshold",),
        stats={"threshold.n": 1.0},
        model_version=MODEL_VERSION,
    )


class ThresholdDetector:
    """Fires when the value exceeds the threshold; score = excess."""

    name = "threshold"
    window = 1

    def __init__(self, threshold: float = 10.0) -> None:
        self.threshold = threshold
        self.seen: list[float] = []

    def observe(self, value: float, ts: datetime) -> DetectorResult | None:
        self.seen.append(value)
        if value > self.threshold:
            return DetectorResult(
                detector=self.name,
                score=value - self.threshold,
                severity=None,
                stats={"n": float(len(self.seen))},
            )
        return None


def make_engine(threshold: float = 10.0) -> DetectionEngine:
    engine = DetectionEngine()
    engine.register(ThresholdDetector(threshold))
    return engine


# ---------------------------------------------------------------- IngestTick


async def test_ingest_tick_publishes_to_broker():
    broker = FakeTickBroker()
    tick = make_tick()

    await IngestTick(broker).execute(tick)

    assert broker.ticks == [tick]


async def test_ingest_batch_returns_count_and_publishes_all():
    broker = FakeTickBroker()
    ticks = [make_tick(value=v) for v in (1.0, 2.0, 3.0)]

    queued = await IngestBatch(broker).execute(ticks)

    assert queued == 3
    assert broker.ticks == ticks


async def test_ingest_batch_accepts_generator():
    broker = FakeTickBroker()

    queued = await IngestBatch(broker).execute(make_tick(value=float(i)) for i in range(4))

    assert queued == 4
    assert len(broker.ticks) == 4


# ---------------------------------------------------------------- ProcessTick


async def test_process_tick_quiet_value_only_records_series_state():
    broker, repo, store = FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore()

    result = await ProcessTick(broker, repo, store, engine_factory=lambda: make_engine()).execute(
        make_tick(value=5.0)
    )

    assert result is None
    assert broker.anomalies == []
    assert repo.items == []
    snapshots = await store.list_series()
    assert len(snapshots) == 1
    assert snapshots[0].series_id == "BRLUSD"
    assert snapshots[0].last_value == 5.0
    assert snapshots[0].last_ts == NOW


async def test_process_tick_anomaly_is_published_persisted_and_returned():
    broker, repo, store = FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore()

    result = await ProcessTick(broker, repo, store, engine_factory=lambda: make_engine()).execute(
        make_tick(value=15.0)
    )

    assert result is not None
    assert result.series_id == "BRLUSD"
    assert result.ts == NOW
    assert result.value == 15.0
    assert result.score == pytest.approx(5.0)
    assert result.severity == "high"  # severity derived from max score (4.0 <= 5.0 < 6.0)
    assert result.detectors == ("threshold",)
    assert result.stats == {"threshold.n": 1.0}
    assert result.model_version == MODEL_VERSION
    assert broker.anomalies == [result]
    assert repo.items == [result]
    assert (await store.list_series())[0].last_value == 15.0


async def test_process_tick_aggregates_multiple_detectors_with_max_score():
    class ExtraDetector:
        name = "extra"
        window = 1

        def observe(self, value: float, ts: datetime) -> DetectorResult | None:
            if value > 12.0:
                return DetectorResult("extra", value - 12.0, None, {})
            return None

    engine = make_engine()
    engine.register(ExtraDetector())
    broker, repo, store = FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore()

    result = await ProcessTick(broker, repo, store, engine_factory=lambda: engine).execute(
        make_tick(value=15.0)
    )

    assert result is not None
    assert result.score == pytest.approx(5.0)  # max(5.0, 3.0)
    assert result.severity == "high"
    assert result.detectors == ("threshold", "extra")
    assert result.stats == {"threshold.n": 1.0}


async def test_process_tick_uses_one_engine_per_series():
    created: list[DetectionEngine] = []

    def factory() -> DetectionEngine:
        engine = make_engine()
        created.append(engine)
        return engine

    process = ProcessTick(
        FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore(), factory
    )

    await process.execute(make_tick(series_id="A", value=5.0))
    await process.execute(make_tick(series_id="A", value=6.0))
    await process.execute(make_tick(series_id="B", value=5.0))

    assert len(created) == 2  # one engine for "A", another for "B"


# --------------------------------------------------------------- EngineRegistry


async def test_engine_registry_reuses_engine_for_same_series():
    registry = EngineRegistry(lambda: make_engine())

    first = registry.get("A")

    assert registry.get("A") is first
    assert registry.get("B") is not first


# ---------------------------------------------------------------- HealthCheck


async def test_health_check_ok_when_all_dependencies_healthy():
    result = await HealthCheck(FakeTickBroker(), FakeAnomalyRepository()).execute()

    assert result == {"status": "ok", "redis": True, "db": True}


async def test_health_check_degraded_when_redis_is_down():
    broker = FakeTickBroker()
    broker.redis_ok = False

    result = await HealthCheck(broker, FakeAnomalyRepository()).execute()

    assert result == {"status": "degraded", "redis": False, "db": True}


async def test_health_check_degraded_when_db_is_down():
    repo = FakeAnomalyRepository()
    repo.db_ok = False

    result = await HealthCheck(FakeTickBroker(), repo).execute()

    assert result == {"status": "degraded", "redis": True, "db": False}


async def test_health_check_survives_ping_exceptions():
    class Boom:
        async def ping(self) -> bool:
            raise RuntimeError("boom")

    result = await HealthCheck(Boom(), Boom()).execute()

    assert result == {"status": "degraded", "redis": False, "db": False}


# ------------------------------------------------------------------ Queries


async def test_query_anomalies_filters_by_series_and_limit():
    repo = FakeAnomalyRepository()
    a1 = make_anomaly("A", score=3.5, ts=NOW)
    a2 = make_anomaly("B", score=4.5, ts=NOW)
    a3 = make_anomaly("A", score=6.5, ts=NOW + timedelta(minutes=1))
    for anomaly in (a1, a2, a3):
        await repo.insert(anomaly)

    got = await QueryAnomalies(repo).execute(series_id="A", limit=1)

    assert got == [a3]


async def test_query_anomalies_without_series_returns_recent():
    repo = FakeAnomalyRepository()
    for i in range(5):
        await repo.insert(make_anomaly(ts=NOW + timedelta(seconds=i)))

    got = await QueryAnomalies(repo).execute(limit=3)

    assert len(got) == 3
    assert got[0].ts == NOW + timedelta(seconds=4)  # newest first


async def test_query_series_returns_snapshots_sorted_by_id():
    store = FakeSeriesStateStore()
    await store.record("B", NOW, 2.0)
    await store.record("A", NOW, 1.0)

    snapshots = await QuerySeries(store).execute()

    assert [s.series_id for s in snapshots] == ["A", "B"]
    assert snapshots[0].last_value == 1.0


# ----------------------------------------------------------------- run_worker


async def test_run_worker_processes_ticks_persists_anomalies_and_acks():
    broker, repo, store = FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore()
    await broker.publish_tick(make_tick(value=5.0))
    await broker.publish_tick(make_tick(value=15.0))
    await broker.publish_tick(make_tick(value=15.0))

    processed = await run_worker(
        broker=broker,
        anomaly_repo=repo,
        series_store=store,
        engine_factory=lambda: make_engine(),
    )

    assert processed == 3
    assert len(broker.acked) == 3
    assert len(broker.anomalies) == 2
    assert len(repo.items) == 2
    assert broker.group_ensured is True


async def test_run_worker_respects_stop_event_before_consuming():
    broker, repo, store = FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore()
    await broker.publish_tick(make_tick(value=15.0))
    stop = asyncio.Event()
    stop.set()

    processed = await run_worker(
        broker=broker,
        anomaly_repo=repo,
        series_store=store,
        engine_factory=lambda: make_engine(),
        stop_event=stop,
    )

    assert processed == 0
    assert broker.acked == []


async def test_run_worker_survives_publish_failures():
    broker, repo, store = FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore()
    broker.fail_publish = True
    await broker.publish_tick(make_tick(value=5.0))
    await broker.publish_tick(make_tick(value=15.0))

    processed = await run_worker(
        broker=broker,
        anomaly_repo=repo,
        series_store=store,
        engine_factory=lambda: make_engine(),
    )

    assert processed == 2
    assert len(broker.acked) == 2
    assert repo.items == []  # publish failed before persistence


async def test_run_worker_survives_persistence_failures():
    broker, repo, store = FakeTickBroker(), FakeAnomalyRepository(), FakeSeriesStateStore()
    repo.fail_insert = True
    await broker.publish_tick(make_tick(value=15.0))

    processed = await run_worker(
        broker=broker,
        anomaly_repo=repo,
        series_store=store,
        engine_factory=lambda: make_engine(),
    )

    assert processed == 1
    assert len(broker.acked) == 1
    assert len(broker.anomalies) == 1  # event was published before the insert failed
