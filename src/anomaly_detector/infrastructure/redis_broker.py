"""Redis Streams adapters: TickBroker and SeriesStateStore implementations."""

from __future__ import annotations

import json
import logging
import os
import socket
from collections.abc import AsyncIterator
from contextlib import suppress
from datetime import datetime
from typing import Any

import redis.asyncio as aioredis

from anomaly_detector.application.ports import AnomalyEvent, SeriesSnapshot, TickEvent
from anomaly_detector.application.serialization import (
    anomaly_from_payload,
    anomaly_to_payload,
    tick_from_payload,
)

logger = logging.getLogger(__name__)

TICKS_STREAM = "ticks"
ANOMALIES_STREAM = "anomalies"
ANOMALY_CHANNEL = "anomalies"
DEFAULT_CONSUMER_GROUP = "detectors"
PAYLOAD_FIELD = "payload"


class RedisStreamBroker:
    """Redis Streams implementation of TickBroker protocol."""

    def __init__(
        self,
        redis_url: str,
        *,
        consumer_group: str = DEFAULT_CONSUMER_GROUP,
        consumer_name: str | None = None,
    ) -> None:
        self._redis = aioredis.from_url(redis_url, decode_responses=True)
        self._group = consumer_group
        self._consumer = consumer_name or f"{socket.gethostname()}:{os.getpid()}"

    @property
    def client(self) -> aioredis.Redis:
        return self._redis

    @property
    def consumer_name(self) -> str:
        return self._consumer

    async def publish_tick(self, tick: TickEvent) -> None:
        payload = json.dumps(tick_to_api_for_redis(tick))
        await self._redis.xadd(TICKS_STREAM, {PAYLOAD_FIELD: payload})

    async def publish_anomaly(self, anomaly: AnomalyEvent) -> None:
        payload = json.dumps(anomaly_to_payload(anomaly))
        # Write to stream and publish to pubsub in one transaction
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.xadd(ANOMALIES_STREAM, {PAYLOAD_FIELD: payload})
            pipe.publish(ANOMALY_CHANNEL, payload)
            await pipe.execute()

    async def ensure_consumer_group(self) -> None:
        try:
            await self._redis.xgroup_create(TICKS_STREAM, self._group, id="$", mkstream=True)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def consume_ticks(self) -> AsyncIterator[tuple[TickEvent, str]]:
        while True:
            resp = await self._redis.xreadgroup(
                self._group, self._consumer, {TICKS_STREAM: ">"}, count=16, block=1000
            )
            for _stream, entries in resp:
                for entry_id, fields in entries:
                    raw = fields.get(PAYLOAD_FIELD)
                    if raw is None:
                        logger.warning("malformed tick entry %s, acking", entry_id)
                        await self._redis.xack(TICKS_STREAM, self._group, entry_id)
                        continue
                    try:
                        tick = tick_from_payload(raw)
                        yield tick, entry_id
                    except Exception as exc:
                        logger.warning("failed to decode tick %s: %s", entry_id, exc)
                        await self._redis.xack(TICKS_STREAM, self._group, entry_id)

    async def ack(self, delivery_tag: str) -> None:
        await self._redis.xack(TICKS_STREAM, self._group, delivery_tag)

    def subscribe_anomalies(self) -> AsyncIterator[AnomalyEvent]:
        async def _gen() -> AsyncIterator[AnomalyEvent]:
            pubsub = self._redis.pubsub()
            try:
                await pubsub.subscribe(ANOMALY_CHANNEL)
                while True:
                    msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if msg and msg["type"] == "message":
                        yield anomaly_from_payload(msg["data"])
            finally:
                await pubsub.unsubscribe(ANOMALY_CHANNEL)
                await pubsub.close()

        return _gen()

    async def ping(self) -> bool:
        try:
            return await self._redis.ping()
        except Exception as exc:
            logger.debug("redis ping failed: %s", exc)
            return False

    async def aclose(self) -> None:
        with suppress(Exception):
            await self._redis.close()
            await self._redis.connection_pool.disconnect()


def tick_to_api_for_redis(tick: TickEvent) -> dict[str, Any]:
    """Convert TickEvent to payload dict for Redis storage."""
    payload: dict[str, Any] = {
        "series_id": tick.series_id,
        "ts": tick.ts.isoformat().replace("+00:00", "Z").replace("Z", "+00:00")
        if tick.ts.tzinfo
        else tick.ts.isoformat(),
        "value": float(tick.value),
    }
    if tick.source is not None:
        payload["source"] = tick.source
    return payload


def ts_to_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=__import__("datetime").timezone.utc)
    return dt.astimezone(__import__("datetime").timezone.utc).isoformat().replace("+00:00", "Z")


class RedisSeriesStateStore:
    """Redis hash-based implementation of SeriesStateStore protocol."""

    SERIES_KEY = "series_state"

    def __init__(self, client: aioredis.Redis) -> None:
        self._redis = client

    @staticmethod
    def build_client(redis_url: str) -> aioredis.Redis:
        return aioredis.from_url(redis_url, decode_responses=True)

    async def record(self, series_id: str, ts: datetime, value: float) -> None:
        snapshot = json.dumps(
            {
                "last_value": float(value),
                "last_ts": ts_to_iso(ts),
            }
        )
        await self._redis.hset(self.SERIES_KEY, series_id, snapshot)

    async def list_series(self) -> list[SeriesSnapshot]:
        raw = await self._redis.hgetall(self.SERIES_KEY)
        out: list[SeriesSnapshot] = []
        for series_id, blob in raw.items():
            data = json.loads(blob)
            out.append(
                SeriesSnapshot(
                    series_id=series_id,
                    last_value=float(data["last_value"]),
                    last_ts=parse_iso_for_series(data["last_ts"]),
                )
            )
        return sorted(out, key=lambda s: s.series_id)

    async def aclose(self) -> None:
        pass


def parse_iso_for_series(raw: str) -> datetime:
    """Parse ISO string with Z or +00:00 to timezone-aware datetime."""
    s = str(raw).replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=__import__("datetime").timezone.utc)
    return dt
