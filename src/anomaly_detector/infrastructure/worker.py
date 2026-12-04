"""Worker entrypoint: consumes ticks from Redis Streams and runs detection."""

from __future__ import annotations

import asyncio
import logging
import signal
from contextlib import suppress

from anomaly_detector.application.use_cases import run_worker
from anomaly_detector.domain.factory import build_default_engine
from anomaly_detector.infrastructure.config import Settings
from anomaly_detector.infrastructure.redis_broker import RedisSeriesStateStore, RedisStreamBroker
from anomaly_detector.infrastructure.timescale_repo import TimescaleAnomalyRepository

logger = logging.getLogger(__name__)


def build_engine_factory(window: int):
    """Create a factory that builds DetectionEngine instances."""

    def factory():
        return build_default_engine(window)

    return factory


async def _run_worker(settings: Settings, stop_event: asyncio.Event) -> None:
    """Internal worker runner with real adapters."""
    broker = RedisStreamBroker(settings.redis_url)
    repo = TimescaleAnomalyRepository(settings.timescale_dsn)
    store = RedisSeriesStateStore(broker.client)

    try:
        # Try to ensure schema (best effort - may fail if DB not reachable)
        with suppress(Exception):
            asyncio.get_running_loop().run_in_executor(None, lambda: None)
        await repo.ensure_schema()
    except Exception as exc:
        logger.warning("failed to ensure DB schema: %s", exc)

    try:
        processed = await run_worker(
            broker=broker,
            anomaly_repo=repo,
            series_store=store,
            engine_factory=build_engine_factory(settings.detector_window),
            stop_event=stop_event,
        )
        logger.info("worker processed %d ticks", processed)
    finally:
        await broker.aclose()
        await repo.aclose()


def main() -> None:
    """Main entry point for the worker process."""
    settings = Settings()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    stop = asyncio.Event()

    def on_signal() -> None:
        logger.info("received shutdown signal")
        stop.set()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    for sig in (signal.SIGINT, signal.SIGTERM):
        with suppress(NotImplementedError):
            loop.add_signal_handler(sig, on_signal)

    try:
        loop.run_until_complete(_run_worker(settings, stop))
    finally:
        loop.close()


if __name__ == "__main__":
    main()
