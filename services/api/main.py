import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://gateway:gateway_password@postgres:5432/euromap77",
)
STATIC_DIR = Path(__file__).parent / "static"


class HealthResponse(BaseModel):
    status: str
    database: str


class MachineSummary(BaseModel):
    machine_id: str
    total_cycles: int
    good_cycles: int
    alarm_cycles: int
    avg_shot_weight_g: float | None
    avg_melt_temp_c: float | None
    avg_mold_temp_c: float | None
    avg_pressure_bar: float | None
    avg_cycle_time_s: float | None
    quality_pct: float
    dlq_count: int


class CycleRecord(BaseModel):
    cycle_counter: int
    machine_status: str
    shot_weight_g: float
    melt_temp_c: float
    mold_temp_c: float
    injection_pressure_bar: float
    cycle_time_s: float
    is_alarm: bool


class DlqEvent(BaseModel):
    id: int
    error_reason: str
    raw_payload: dict[str, Any] | str


pool: ConnectionPool | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global pool
    pool = ConnectionPool(conninfo=DATABASE_URL, min_size=2, max_size=10, open=True)
    try:
        yield
    finally:
        pool.close()


app = FastAPI(title="EUROMAP 77 IIoT Gateway API", lifespan=lifespan)


def get_pool() -> ConnectionPool:
    if pool is None:
        raise HTTPException(status_code=503, detail="Database pool not initialized")
    return pool


@app.get("/", include_in_schema=False)
def serve_dashboard():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health", response_model=HealthResponse)
def health():
    with get_pool().connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1;")
    return HealthResponse(status="ok", database="reachable")


@app.get("/machines/{machine_id}/summary", response_model=MachineSummary)
def machine_summary(machine_id: str):
    with get_pool().connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) AS total_cycles,
                COUNT(*) FILTER (WHERE NOT is_alarm) AS good_cycles,
                COUNT(*) FILTER (WHERE is_alarm) AS alarm_cycles,
                ROUND(AVG(shot_weight_g)::numeric, 2) AS avg_shot_weight_g,
                ROUND(AVG(melt_temp_c)::numeric, 1) AS avg_melt_temp_c,
                ROUND(AVG(mold_temp_c)::numeric, 1) AS avg_mold_temp_c,
                ROUND(AVG(injection_pressure_bar)::numeric, 1) AS avg_pressure_bar,
                ROUND(AVG(cycle_time_s)::numeric, 2) AS avg_cycle_time_s
            FROM injection_cycles
            WHERE machine_id = %s
            """,
            (machine_id,),
        )
        stats = cur.fetchone()
        cur.execute(
            "SELECT COUNT(*) AS dlq_count FROM dead_letter_events WHERE machine_id = %s",
            (machine_id,),
        )
        dlq = cur.fetchone()

    total = stats["total_cycles"] or 0
    good = stats["good_cycles"] or 0
    quality_pct = round((good / total) * 100.0, 1) if total > 0 else 0.0

    return MachineSummary(
        machine_id=machine_id,
        total_cycles=total,
        good_cycles=good,
        alarm_cycles=stats["alarm_cycles"] or 0,
        avg_shot_weight_g=float(stats["avg_shot_weight_g"]) if stats["avg_shot_weight_g"] is not None else None,
        avg_melt_temp_c=float(stats["avg_melt_temp_c"]) if stats["avg_melt_temp_c"] is not None else None,
        avg_mold_temp_c=float(stats["avg_mold_temp_c"]) if stats["avg_mold_temp_c"] is not None else None,
        avg_pressure_bar=float(stats["avg_pressure_bar"]) if stats["avg_pressure_bar"] is not None else None,
        avg_cycle_time_s=float(stats["avg_cycle_time_s"]) if stats["avg_cycle_time_s"] is not None else None,
        quality_pct=quality_pct,
        dlq_count=dlq["dlq_count"] or 0,
    )


@app.get("/machines/{machine_id}/cycles", response_model=list[CycleRecord])
def recent_cycles(machine_id: str, limit: int = 15):
    with get_pool().connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT cycle_counter, machine_status, shot_weight_g, melt_temp_c,
                   mold_temp_c, injection_pressure_bar, cycle_time_s, is_alarm
            FROM injection_cycles
            WHERE machine_id = %s
            ORDER BY cycle_counter DESC
            LIMIT %s
            """,
            (machine_id, limit),
        )
        return cur.fetchall()


@app.get("/machines/{machine_id}/dlq", response_model=list[DlqEvent])
def recent_dlq(machine_id: str, limit: int = 10):
    with get_pool().connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT id, error_reason, raw_payload
            FROM dead_letter_events
            WHERE machine_id = %s
            ORDER BY id DESC
            LIMIT %s
            """,
            (machine_id, limit),
        )
        return cur.fetchall()
