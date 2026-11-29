import csv
import io
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("euromap77.api")

API_REQUESTS = Counter("euromap77_api_requests_total", "Total API requests", ["method", "path", "status"])
FLEET_CYCLES = Gauge("euromap77_machine_cycles_total", "Total valid cycles per machine", ["machine_id"])
FLEET_DLQ = Gauge("euromap77_machine_dlq_total", "Total quarantined DLQ events per machine", ["machine_id"])

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://gateway:gateway_password@postgres:5432/euromap77",
)
IDEAL_CYCLE_TIME_S = float(os.getenv("IDEAL_CYCLE_TIME_S", "14.0"))
SPEC_USL_G = float(os.getenv("SPEC_USL_G", "44.0"))
SPEC_LSL_G = float(os.getenv("SPEC_LSL_G", "41.0"))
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
    availability_pct: float
    performance_pct: float
    quality_pct: float
    oee_pct: float
    spc_mean_g: float | None
    spc_ucl_g: float | None
    spc_lcl_g: float | None
    spc_cpk: float | None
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

@app.middleware("http")
async def log_and_count_requests(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = round((time.perf_counter() - start) * 1000, 2)
    if request.url.path != "/metrics":
        API_REQUESTS.labels(request.method, request.url.path, str(response.status_code)).inc()
        logger.info(json.dumps({
            "service": "api",
            "event": "http_request",
            "method": request.method,
            "path": request.url.path,
            "status": response.status_code,
            "duration_ms": duration_ms,
        }))
    return response


@app.get("/metrics", include_in_schema=False)
def metrics():
    with get_pool().connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT machine_id, COUNT(*) FROM injection_cycles GROUP BY machine_id")
        for mid, count in cur.fetchall():
            FLEET_CYCLES.labels(mid).set(count)
        cur.execute("SELECT machine_id, COUNT(*) FROM dead_letter_events GROUP BY machine_id")
        for mid, count in cur.fetchall():
            FLEET_DLQ.labels(mid).set(count)
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)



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


@app.get("/machines", response_model=list[str])
def list_machines():
    with get_pool().connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT DISTINCT machine_id FROM injection_cycles ORDER BY machine_id ASC")
        return [row[0] for row in cur.fetchall()]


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
        cur.execute(
            """
            WITH recent AS (
                SELECT shot_weight_g
                FROM injection_cycles
                WHERE machine_id = %s
                ORDER BY cycle_counter DESC
                LIMIT 30
            )
            SELECT
                AVG(shot_weight_g) AS spc_mean_g,
                COALESCE(STDDEV_SAMP(shot_weight_g), 0) AS spc_stddev_g
            FROM recent
            """,
            (machine_id,),
        )
        spc = cur.fetchone()

    total = stats["total_cycles"] or 0
    good = stats["good_cycles"] or 0
    dlq_count = dlq["dlq_count"] or 0
    avg_ct = float(stats["avg_cycle_time_s"]) if stats["avg_cycle_time_s"] is not None else None

    availability_pct = round((total / (total + dlq_count)) * 100.0, 1) if (total + dlq_count) > 0 else 0.0
    performance_pct = min(100.0, round((IDEAL_CYCLE_TIME_S / avg_ct) * 100.0, 1)) if avg_ct and avg_ct > 0 else 0.0
    quality_pct = round((good / total) * 100.0, 1) if total > 0 else 0.0
    oee_pct = round((availability_pct / 100.0) * (performance_pct / 100.0) * (quality_pct / 100.0) * 100.0, 1)

    spc_mean = round(float(spc["spc_mean_g"]), 2) if spc and spc["spc_mean_g"] is not None else None
    spc_std = float(spc["spc_stddev_g"]) if spc and spc["spc_stddev_g"] is not None else 0.0
    spc_ucl = round(spc_mean + (3.0 * spc_std), 2) if spc_mean is not None else None
    spc_lcl = round(spc_mean - (3.0 * spc_std), 2) if spc_mean is not None else None
    spc_cpk = (
        round(min((SPEC_USL_G - spc_mean) / (3.0 * spc_std), (spc_mean - SPEC_LSL_G) / (3.0 * spc_std)), 2)
        if spc_mean is not None and spc_std > 0
        else None
    )

    return MachineSummary(
        machine_id=machine_id,
        total_cycles=total,
        good_cycles=good,
        alarm_cycles=stats["alarm_cycles"] or 0,
        avg_shot_weight_g=float(stats["avg_shot_weight_g"]) if stats["avg_shot_weight_g"] is not None else None,
        avg_melt_temp_c=float(stats["avg_melt_temp_c"]) if stats["avg_melt_temp_c"] is not None else None,
        avg_mold_temp_c=float(stats["avg_mold_temp_c"]) if stats["avg_mold_temp_c"] is not None else None,
        avg_pressure_bar=float(stats["avg_pressure_bar"]) if stats["avg_pressure_bar"] is not None else None,
        avg_cycle_time_s=avg_ct,
        availability_pct=availability_pct,
        performance_pct=performance_pct,
        quality_pct=quality_pct,
        oee_pct=oee_pct,
        spc_mean_g=spc_mean,
        spc_ucl_g=spc_ucl,
        spc_lcl_g=spc_lcl,
        spc_cpk=spc_cpk,
        dlq_count=dlq_count,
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


@app.delete("/machines/{machine_id}/dlq")
def clear_dlq(machine_id: str):
    with get_pool().connection() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM dead_letter_events WHERE machine_id = %s", (machine_id,))
        deleted = cur.rowcount
    return {"machine_id": machine_id, "deleted": deleted}


@app.get("/machines/{machine_id}/export.csv")
def export_cycles_csv(machine_id: str):
    def iter_csv():
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([
            "cycle_counter", "machine_status", "shot_weight_g",
            "melt_temp_c", "mold_temp_c", "injection_pressure_bar",
            "cycle_time_s", "is_alarm",
        ])
        yield buf.getvalue()
        buf.seek(0)
        buf.truncate(0)

        with get_pool().connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT cycle_counter, machine_status, shot_weight_g, melt_temp_c,
                       mold_temp_c, injection_pressure_bar, cycle_time_s, is_alarm
                FROM injection_cycles
                WHERE machine_id = %s
                ORDER BY cycle_counter DESC
                """,
                (machine_id,),
            )
            while True:
                rows = cur.fetchmany(500)
                if not rows:
                    break
                writer.writerows(rows)
                yield buf.getvalue()
                buf.seek(0)
                buf.truncate(0)

    headers = {"Content-Disposition": f'attachment; filename="{machine_id}_cycles.csv"'}
    return StreamingResponse(iter_csv(), media_type="text/csv", headers=headers)
