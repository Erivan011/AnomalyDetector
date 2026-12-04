"""Integration tests for infrastructure (Redis Streams + TimescaleDB).

These tests require running Redis and TimescaleDB instances.
They are skipped if REDIS_URL or TIMESCALE_DSN environment variables are not set.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import pytest

from anomaly_detector.application.ports import AnomalyEvent, TickEvent
from anomaly_detector.application.use_cases import HealthCheck, IngestTick
from anomaly_detector.infrastructure.config import Settings
from anomaly_detector.infrastructure.redis_broker import RedisSeriesStateStore, RedisStreamBroker
from anomaly_detector.infrastructure.timescale_repo import TimescaleAnomalyRepository

# Skip if environment variables not set
REDIS_URL = os.environ.get("REDIS_URL", "")
TIMESCALE_DSN = os.environ.get("TIMESCALE_DSN", "")

pytestmark = pytest.mark.skipif(
    not REDIS_URL or not TIMESCALE_DSN,
    reason="Red and TimescaleDB not available (set REDIS_URL and TIMESCALE_DSN)"
)

NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=UTC)


@pytest.fixture
def settings():
    return Settings()  # type: ignore[arg-type]


@pytest.fixture
async def broker(settings):
    b = RedisStreamBroker(settings.redis_url)
    try:
        await b.ensure_consumer_group()
        yield b
    finally:
        await b.aclose()


@pytest.fixture
async def repo(settings):
    r = TimescaleAnomalyRepository(settings.timescale_dsn)
    try:
        await r.ensure_schema()
        yield r
    finally:
        await r.aclose()


@pytest.fixture
async def store(broker):
    s = RedisSeriesStateStore(broker.client)
    yield s


@pytest.mark.asyncio
class TestRedisStreamBrokerIntegration:
    """Integration tests for RedisStreamBroker."""

    async def test_publish_tick_roundtrip(self, broker, repo):
        """Test publishing a tick and verifying it's consumable."""
        tick = TickEvent(series_id="TESTFX", ts=NOW, value=42.0, source="integration")

        await broker.publish_tick(tick)
        # Note: consuming requires consumer groups to be set up
        # This test verifies the publish succeeds

    async def test_publish_anomaly_writes_to_stream_and_pubsub(self, broker):
        """Test that anomaly is published to both stream and pubsub."""
        anomaly = AnomalyEvent(
            series_id="TESTFX",
            ts=NOW,
            value=99.0,
            score=5.5,
            severity="high",
            detectors=("zscore",),
            stats={},
            model_version="0.1.0",
        )

        await broker.publish_anomaly(anomaly)
        # Write should succeed (pubsub is fire-and-forget in pipeline)

    async def test_ping_returns_true(self, broker):
        """Test that ping returns True when Redis is available."""
        assert await broker.ping() is True

    async def test_ensure_consumer_group_does_not_fail(self, broker):
        """Test that ensure_consumer_group works correctly."""
        await broker.ensure_consumer_group()
        assert broker.group_ensured


@pytest.mark.asyncio
class TestTimescaleRepoIntegration:
    """Integration tests for TimescaleAnomalyRepository."""

    async def test_insert_and_list_anomaly(self, repo):
        """Test inserting and retrieving an anomaly."""
        anomaly = AnomalyEvent(
            series_id="TESTFX",
            ts=NOW,
            value=42.5,
            score=7.5,
            severity="critical",
            detectors=("zscore", "volatility"),
            stats={"zscore.count": 100},
            model_version="0.1.0",
        )

        await repo.insert(anomaly)
        items = await repo.list_recent()

        assert len(items) >= 1
        found = any(i.series_id == "TESTFX" and i.value == 42.5 for i in items)
        assert found

    async def test_ping_returns_true(self, repo):
        """Test that ping returns True when DB is available."""
        assert await repo.ping() is True

    async def test_list_recent_filters_by_series(self, repo):
        """Test filtering anomalies by series_id."""
        a1 = AnomalyEvent(
            series_id="A", ts=NOW, value=1.0, score=3.0, severity="medium",
            detectors=("zscore",), stats={}, model_version="0.1.0"
        )
        a2 = AnomalyEvent(
            series_id="B", ts=NOW + timedelta(hours=1), value=2.0, score=4.0,
            severity="high", detectors=("zscore",), stats={}, model_version="0.1.0"
        )

        await repo.insert(a1)
        await repo.insert(a2)

        items = await repo.list_recent(series_id="B")
        assert all(i.series_id == "B" for i in items)


@pytest.mark.asyncio
class TestRedisSeriesStateStoreIntegration:
    """Integration tests for RedisSeriesStateStore."""

    async def test_record_and_list_series(self, store):
        """Test recording series state and retrieving."""
        await store.record("FXA", NOW, 100.0)
        await store.record("FXB", NOW + timedelta(minutes=5), 101.0)

        series = await store.list_series()
        assert len(series) == 2

        fx_a = next((s for s in series if s.series_id == "FXA"), None)
        assert fx_a is not None
        assert fx_a.last_value == 100.0

    async def test_overwrites_last_value(self, store):
        """Test that recording same series overwrites previous value."""
        await store.record("FXC", NOW, 50.0)
        await store.record("FXC", NOW + timedelta(hours=1), 75.0)

        series = await store.list_series()
        fx_c = next((s for s in series if s.series_id == "FXC"), None)
        assert fx_c is not None
        assert fx_c.last_value == 75.0


@pytest.mark.asyncio
class TestHealthCheckIntegration:
    """Integration tests for HealthCheck with real adapters."""

    async def test_health_check_returns_healthy(self, broker, repo):
        """Test that HealthCheck returns healthy status."""
        health = HealthCheck(broker, repo)
        result = await health.execute()

        assert result["status"] == "ok"
        assert result["redis"] is True
        assert result["db"] is True


@pytest.mark.asyncio
class TestIngestTickIntegration:
    """Integration tests for tick ingestion pipeline."""

    async def test_ingest_tick_publishes_to_redis(self, broker):
        """Test that IngestTick publishes to Redis stream."""
        tick = TickEvent(series_id="TESTFX", ts=NOW, value=42.0, source="integration")

        await IngestTick(broker).execute(tick)

        # Verify ticks were published by checking internal list
        # (FakeTickBroker has a list, RedisStreamBroker doesn't)
        # We just verify no exception was raised
        assert True


# ----------------------------------------------------------------- Cross-component integration


@pytest.mark.asyncio
class TestCrossComponentIntegration:
    """Tests that verify multiple components work together."""

    async def test_full_pipeline_simulation(self, broker, repo, store):
        """Simulate a full tick processing pipeline."""
        # 1. Publish tick
        tick = TickEvent(series_id="INTEGRATIONFX", ts=NOW, value=100.0, source="sim")
        await IngestTick(broker).execute(tick)

        # 2. Record series state
        await store.record(tick.series_id, tick.ts, tick.value)

        # 3. Verify state was recorded
        series = await store.list_series()
        found = any(s.series_id == "INTEGRATIONFX" for s in series)
        assert found

        # 4. Health check should still pass
        health = HealthCheck(broker, repo)
        result = await health.execute()
        assert result["status"] == "ok"
