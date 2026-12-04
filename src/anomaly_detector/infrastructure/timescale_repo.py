"""TimescaleDB repository implementation for persisting anomalies."""

from __future__ import annotations

import logging
from typing import Any

import psycopg

from anomaly_detector.application.ports import AnomalyEvent
from anomaly_detector.application.use_cases import MODEL_VERSION

logger = logging.getLogger(__name__)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS anomalies (
    id BIGSERIAL PRIMARY KEY,
    series_id TEXT NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    severity TEXT NOT NULL,
    detectors TEXT[] NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now()
);
"""

CREATE_HYPERTABLE_SQL = "SELECT create_hypertable('anomalies', 'ts', if_not_exists => TRUE)"

INSERT_SQL = """
INSERT INTO anomalies (series_id, ts, value, score, severity, detectors)
VALUES (%s, %s, %s, %s, %s, %s)
"""

_LIST_COLUMNS = "id, series_id, ts, value, score, severity, detectors"


def build_list_query(series_id: str | None, limit: int) -> tuple[str, list[Any]]:
    """Build list_recent SQL query and parameters."""
    if series_id is None:
        sql = f"SELECT {_LIST_COLUMNS} FROM anomalies ORDER BY ts DESC, id DESC LIMIT %s"  # nosec B608
        return sql, [limit]
    sql = f"SELECT {_LIST_COLUMNS} FROM anomalies WHERE series_id = %s ORDER BY ts DESC, id DESC LIMIT %s"  # nosec B608
    return sql, [series_id, limit]


class TimescaleAnomalyRepository:
    """TimescaleDB implementation of AnomalyRepository protocol."""

    def __init__(self, dsn: str, connect_timeout: float = 2.0) -> None:
        self._dsn = f"{dsn}?connect_timeout={int(connect_timeout)}"
        self._conn: psycopg.AsyncConnection[Any] | None = None

    async def _connection(self) -> psycopg.AsyncConnection[Any]:
        if self._conn is None or self._conn.closed:
            self._conn = await psycopg.AsyncConnection.connect(self._dsn)
        return self._conn

    async def ensure_schema(self) -> None:
        conn = await self._connection()
        async with conn.cursor() as cur:
            await cur.execute(SCHEMA_SQL)
            await cur.execute(CREATE_HYPERTABLE_SQL)
        await conn.commit()

    async def insert(self, anomaly: AnomalyEvent) -> None:
        conn = await self._connection()
        async with conn.cursor() as cur:
            await cur.execute(
                INSERT_SQL,
                (
                    anomaly.series_id,
                    anomaly.ts,
                    anomaly.value,
                    anomaly.score,
                    anomaly.severity,
                    list(anomaly.detectors),
                ),
            )
        await conn.commit()

    async def list_recent(
        self, series_id: str | None = None, limit: int = 100
    ) -> list[AnomalyEvent]:
        conn = await self._connection()
        sql, params = build_list_query(series_id, limit)
        async with conn.cursor() as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()

        return [
            AnomalyEvent(
                series_id=row[1],
                ts=row[2],
                value=float(row[3]),
                score=float(row[4]),
                severity=row[5],
                detectors=tuple(row[6]) if row[6] else (),
                stats={},
                model_version=MODEL_VERSION,
            )
            for row in rows
        ]

    async def ping(self) -> bool:
        try:
            conn = await self._connection()
            async with conn.cursor() as cur:
                await cur.execute("SELECT 1")
                await cur.fetchone()
            return True
        except Exception as exc:
            logger.debug("database ping failed: %s", exc)
            return False

    async def aclose(self) -> None:
        if self._conn is not None and not self._conn.closed:
            await self._conn.close()
            self._conn = None
