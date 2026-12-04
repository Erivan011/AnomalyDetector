"""Unit tests for infrastructure fakes (in-memory test doubles)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from anomaly_detector.application.ports import AnomalyEvent, TickEvent
from anomaly_detector.application.use_cases import MODEL_VERSION
from anomaly_detector.infrastructure.fakes import (
    FakeAnomalyRepository,
    FakeSeriesStateStore,
    FakeTickBroker,
)

NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=UTC)


def make_tick(**overrides) -> TickEvent:
    data = {
        "series_id": "BRLUSD",
        "ts": NOW,
        "value": 5.0,
        "source": "synthetic",
    }
    data.update(overrides)
    return TickEvent(**data)


def make_anomaly(**overrides) -> AnomalyEvent:
    data = {
        "series_id": "BRLUSD",
        "ts": NOW,
        "value": 5.5,
        "score": 4.2,
        "severity": "high",
        "detectors": ("threshold",),
        "stats": {"threshold.n": 1.0},
        "model_version": MODEL_VERSION,
    }
    data.update(overrides)
    return AnomalyEvent(**data)


# ---------------------------------------------------------------- FakeTickBroker


async def test_fake_broker_publishes_and_records_ticks():
    broker = FakeTickBroker()
    tick = make_tick()

    await broker.publish_tick(tick)
    await broker.publish_tick(make_tick(value=10.0))

    assert len(broker.ticks) == 2
    assert broker.ticks[0] == tick


async def test_fake_broker_publishes_anomalies():
    broker = FakeTickBroker()
    anomaly = make_anomaly()

    await broker.publish_anomaly(anomaly)

    assert len(broker.anomalies) == 1
    assert broker.anomalies[0] == anomaly


async def test_fake_broker_fail_publish_raises():
    broker = FakeTickBroker()
    broker.fail_publish = True

    with pytest.raises(RuntimeError, match="publish failed"):
        await broker.publish_anomaly(make_anomaly())


async def test_fake_broker_track_acks():
    broker = FakeTickBroker()

    await broker.ack("123")
    await broker.ack("456")

    assert broker.acked == ["123", "456"]


async def test_fake_broker_ping_returns_status():
    broker = FakeTickBroker()

    assert await broker.ping() is True
    broker.redis_ok = False
    assert await broker.ping() is False


async def test_fake_broker_group_ensured():
    broker = FakeTickBroker()

    assert broker.group_ensured is False

    await broker.ensure_consumer_group()

    assert broker.group_ensured is True
    assert "detectors" in broker.groups


# ---------------------------------------------------------------- FakeAnomalyRepository


async def test_fake_repo_insert_and_list():
    repo = FakeAnomalyRepository()
    # Use different timestamps to ensure deterministic ordering
    a1 = make_anomaly(score=3.0, series_id="BRLUSD", ts=NOW)
    a2 = make_anomaly(score=4.0, series_id="EURUSD", ts=NOW + timedelta(seconds=1))

    await repo.insert(a1)
    await repo.insert(a2)

    items = await repo.list_recent()
    assert len(items) == 2
    # a2 should be first (newer timestamp)
    assert items[0] == a2
    assert items[1] == a1


async def test_fake_repo_filters_by_series():
    repo = FakeAnomalyRepository()
    await repo.insert(make_anomaly(series_id="A"))
    await repo.insert(make_anomaly(series_id="B"))
    await repo.insert(make_anomaly(series_id="A"))

    items = await repo.list_recent(series_id="A")
    assert len(items) == 2
    for item in items:
        assert item.series_id == "A"


async def test_fake_repo_respects_limit():
    repo = FakeAnomalyRepository()
    for _ in range(10):
        await repo.insert(make_anomaly())

    items = await repo.list_recent(limit=3)
    assert len(items) == 3


async def test_fake_repo_fail_insert_raises():
    repo = FakeAnomalyRepository()
    repo.fail_insert = True

    with pytest.raises(RuntimeError, match="insert failed"):
        await repo.insert(make_anomaly())


async def test_fake_repo_ping_returns_status():
    repo = FakeAnomalyRepository()

    assert await repo.ping() is True
    repo.db_ok = False
    assert await repo.ping() is False


# ---------------------------------------------------------------- FakeSeriesStateStore


async def test_fake_store_record_and_list():
    store = FakeSeriesStateStore()

    await store.record("A", NOW, 1.0)
    await store.record("B", NOW, 2.0)

    series = await store.list_series()
    assert len(series) == 2
    assert series[0].series_id == "A"
    assert series[0].last_value == 1.0
    assert series[1].series_id == "B"
    assert series[1].last_value == 2.0


async def test_fake_store_overwrites_last():
    store = FakeSeriesStateStore()

    await store.record("A", NOW, 1.0)
    await store.record("A", NOW + timedelta(hours=1), 5.0)

    series = await store.list_series()
    assert len(series) == 1
    assert series[0].last_value == 5.0
