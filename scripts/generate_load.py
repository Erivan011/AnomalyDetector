#!/usr/bin/env python3
"""Synthetic load generator: sine wave + noise + injected anomalies.

Publishes ticks via the tick API or directly to Redis XADD.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import random as py_random
import sys
from datetime import UTC, datetime

import httpx
import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

DEFAULT_TICKS_STREAM = "ticks"
DEFAULT_ANOMALIES_STREAM = "anomalies"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Generate synthetic tick data for AnomalyDetector")
    p.add_argument("--count", type=int, default=1000, help="Total number of ticks to generate")
    p.add_argument("--rate", type=float, default=10.0, help="Ticks per second")
    p.add_argument("--frequency", type=float, default=0.1, help="Sine wave frequency (cycles per 100 ticks)")
    p.add_argument("--amplitude", type=float, default=5.0, help="Sine wave amplitude")
    p.add_argument("--noise", type=float, default=0.5, help="Noise standard deviation")
    p.add_argument("--anomaly-every", type=int, default=50, help="Inject anomaly every N ticks")
    p.add_argument("--anomaly-magnitude", type=float, default=10.0, help="Anomaly multiplier")
    p.add_argument("--series-id", type=str, default="TESTFX", help="Series ID for all ticks")
    p.add_argument("--source", type=str, default="load-gen", help="Source label for ticks")
    p.add_argument("--api-url", type=str, help="Base URL for tick API (e.g., http://localhost:8000)")
    p.add_argument("--redis-url", type=str, help="Redis URL for direct XADD (e.g., redis://localhost:6379/0)")
    p.add_argument("--verbose", "-v", action="store_true", help="Verbose output")
    return p.parse_args()


def make_tick_value(i: int, rng: py_random.Random, args: argparse.Namespace) -> float:
    """Generate a single tick value with sine, noise, and optional anomaly."""
    # Base sine wave
    base = math.sin(2 * math.pi * i * args.frequency / 100) * args.amplitude + 5.0

    # Add Gaussian noise
    noisy = base + rng.gauss(0.0, args.noise)

    # Inject anomaly
    if args.anomaly_every > 0 and i > 0 and i % args.anomaly_every == 0:
        noisy += args.anomaly_magnitude * (1 + rng.gauss(0.0, 0.1))

    return noisy


def current_iso_utc() -> str:
    """Get current UTC time as ISO 8601 with Z suffix."""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


async def publish_via_api(client: httpx.AsyncClient, args: argparse.Namespace, i: int, value: float) -> None:
    """Publish a tick via the REST API."""
    ts = current_iso_utc()
    payload = {
        "series_id": args.series_id,
        "ts": ts,
        "value": value,
        "source": args.source,
    }
    response = await client.post(f"{args.api_url.rstrip('/')}/api/v1/ticks", json=payload)
    if response.status_code != 202:
        logger.warning("tick %d API error: %s", i, response.text)


async def publish_via_redis(redis: aioredis.Redis, args: argparse.Namespace, i: int, value: float) -> None:
    """Publish a tick directly to Redis stream."""
    ts = current_iso_utc()
    payload = json.dumps({
        "series_id": args.series_id,
        "ts": ts,
        "value": value,
        "source": args.source,
    })
    await redis.xadd(DEFAULT_TICKS_STREAM, {"payload": payload})


async def run_generator(args: argparse.Namespace) -> int:
    """Run the generator and return count of ticks published."""
    rng = py_random.Random(42)  # Deterministic seed for reproducibility
    delay = 1.0 / args.rate if args.rate > 0 else 0.01

    if args.api_url and args.redis_url:
        client = httpx.AsyncClient(timeout=5.0)
        redis = aioredis.from_url(args.redis_url, decode_responses=True)
    elif args.api_url:
        client = httpx.AsyncClient(timeout=5.0)
        redis = None  # type: ignore
    elif args.redis_url:
        client = None  # type: ignore
        redis = aioredis.from_url(args.redis_url, decode_responses=True)
    else:
        print("error: either --api-url or --redis-url must be provided", file=sys.stderr)
        return 0

    count = 0
    try:
        for i in range(args.count):
            value = make_tick_value(i, rng, args)

            if client is not None:
                await publish_via_api(client, args, i, value)
            if redis is not None:
                await publish_via_redis(redis, args, i, value)

            count += 1
            if args.verbose and i % 100 == 0:
                logger.info("generated %d/%d ticks...", i, args.count)

            if delay > 0:
                await asyncio.sleep(delay)
    finally:
        if client is not None:
            await client.aclose()
        if redis is not None:
            await redis.close()
            await redis.connection_pool.disconnect()

    return count


def main() -> None:
    args = parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    count = asyncio.run(run_generator(args))
    logger.info("generator complete: %d ticks published", count)


if __name__ == "__main__":
    main()
