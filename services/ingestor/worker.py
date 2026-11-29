import asyncio
import contextlib
import json
import logging
import os

import psycopg
from asyncua import Client
from buffer import StoreAndForwardBuffer

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://gateway:gateway_password@postgres:5432/euromap77",
)
NAMESPACE_URI = os.getenv("NAMESPACE_URI", "http://euromap.org/euromap77")
POLL_INTERVAL_S = float(os.getenv("POLL_INTERVAL_S", "2.0"))
BUFFER_DB_PATH = os.getenv("BUFFER_DB_PATH", "/tmp/euromap77_buffer.db")

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("euromap77.ingestor")


def log_event(event: str, **fields: object) -> None:
    logger.info(json.dumps({"service": "ingestor", "event": event, **fields}, default=str))

MACHINES_CONFIG = os.getenv(
    "MACHINES_CONFIG",
    "IMM-01=opc.tcp://sim_press_1:4840/euromap77/",
)


def parse_machines(config: str) -> list[tuple[str, str]]:
    machines: list[tuple[str, str]] = []
    for entry in config.split(","):
        entry = entry.strip()
        if "=" in entry:
            machine_id, url = entry.split("=", 1)
            machines.append((machine_id.strip(), url.strip()))
    return machines


def validate_cycle(payload: dict) -> tuple[bool, str]:
    try:
        cycle_counter = int(payload["cycle_counter"])
        shot_weight_g = float(payload["shot_weight_g"])
        melt_temp_c = float(payload["melt_temp_c"])
        mold_temp_c = float(payload["mold_temp_c"])
        pressure_bar = float(payload["injection_pressure_bar"])
        cycle_time_s = float(payload["cycle_time_s"])
        status = str(payload["machine_status"]).strip()
    except (KeyError, TypeError, ValueError) as exc:
        return False, f"Type/schema error: {exc}"

    if cycle_counter <= 0:
        return False, f"Invalid cycle_counter: {cycle_counter}"
    if status == "DATA_FAULT":
        return False, "Machine reported DATA_FAULT status"
    if not (0.1 <= shot_weight_g <= 5000.0):
        return False, f"shot_weight_g out of bounds: {shot_weight_g}"
    if not (50.0 <= melt_temp_c <= 450.0):
        return False, f"melt_temp_c out of bounds: {melt_temp_c}"
    if not (5.0 <= mold_temp_c <= 250.0):
        return False, f"mold_temp_c out of bounds: {mold_temp_c}"
    if not (1.0 <= pressure_bar <= 3500.0):
        return False, f"injection_pressure_bar out of bounds: {pressure_bar}"
    if not (1.0 <= cycle_time_s <= 600.0):
        return False, f"cycle_time_s out of bounds: {cycle_time_s}"

    return True, ""


def write_dead_letter(conn: psycopg.Connection, machine_id: str, payload: dict, reason: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dead_letter_events (machine_id, raw_payload, error_reason)
            VALUES (%s, %s, %s)
            """,
            (machine_id, json.dumps(payload, default=str), reason),
        )
    conn.commit()


def write_cycle(conn: psycopg.Connection, machine_id: str, payload: dict) -> None:
    status = str(payload["machine_status"]).strip()
    is_alarm = status == "ALARM"
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO injection_cycles (
                machine_id, cycle_counter, shot_weight_g, melt_temp_c,
                mold_temp_c, injection_pressure_bar, cycle_time_s,
                machine_status, is_alarm
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (machine_id, cycle_counter) DO NOTHING
            """,
            (
                machine_id,
                int(payload["cycle_counter"]),
                float(payload["shot_weight_g"]),
                float(payload["melt_temp_c"]),
                float(payload["mold_temp_c"]),
                float(payload["injection_pressure_bar"]),
                float(payload["cycle_time_s"]),
                status,
                is_alarm,
            ),
        )
    conn.commit()


def flush_buffer(conn: psycopg.Connection, buf: StoreAndForwardBuffer) -> int:
    flushed = 0
    while True:
        batch = buf.peek_batch(limit=50)
        if not batch:
            break
        done_ids: list[int] = []
        for item in batch:
            if item["event_type"] == "cycle":
                write_cycle(conn, item["machine_id"], item["payload"])
            else:
                write_dead_letter(conn, item["machine_id"], item["payload"], item["reason"] or "Unknown")
            done_ids.append(item["id"])
        buf.delete_ids(done_ids)
        flushed += len(done_ids)
    return flushed


async def read_snapshot(client: Client, idx: int, machine_id: str) -> dict:
    imm = await client.nodes.objects.get_child([f"{idx}:{machine_id}"])
    status_obj = await imm.get_child([f"{idx}:MachineStatus"])
    job_obj = await imm.get_child([f"{idx}:ActiveJob"])

    nodes = {
        "cycle_counter": await job_obj.get_child([f"{idx}:CycleCounter"]),
        "shot_weight_g": await job_obj.get_child([f"{idx}:ShotWeightG"]),
        "cycle_time_s": await job_obj.get_child([f"{idx}:CycleTimeS"]),
        "melt_temp_c": await status_obj.get_child([f"{idx}:MeltTempC"]),
        "mold_temp_c": await status_obj.get_child([f"{idx}:MoldTempC"]),
        "injection_pressure_bar": await status_obj.get_child([f"{idx}:InjectionPressureBar"]),
        "machine_status": await status_obj.get_child([f"{idx}:Status"]),
    }
    return {key: await node.read_value() for key, node in nodes.items()}


async def poll_machine(
    machine_id: str,
    opcua_url: str,
    buf: StoreAndForwardBuffer,
    buf_lock: asyncio.Lock,
) -> None:
    last_seen_cycle = -1
    db_conn: psycopg.Connection | None = None

    while True:
        try:
            async with Client(url=opcua_url) as client:
                idx = await client.get_namespace_index(NAMESPACE_URI)
                log_event("opcua_connected", machine_id=machine_id, url=opcua_url, namespace_idx=idx)

                while True:
                    snapshot = await read_snapshot(client, idx, machine_id)
                    cycle_num = snapshot.get("cycle_counter")

                    if cycle_num is not None and cycle_num != last_seen_cycle:
                        is_valid, reason = validate_cycle(snapshot)
                        event_type = "cycle" if is_valid else "dlq"
                        last_seen_cycle = cycle_num

                        try:
                            if db_conn is None or db_conn.closed:
                                db_conn = psycopg.connect(DATABASE_URL)
                            async with buf_lock:
                                flushed = flush_buffer(db_conn, buf)
                            if flushed:
                                log_event("buffer_flushed", machine_id=machine_id, count=flushed)

                            if is_valid:
                                write_cycle(db_conn, machine_id, snapshot)
                                log_event("cycle_saved", machine_id=machine_id, cycle=cycle_num, status=snapshot["machine_status"])
                            else:
                                write_dead_letter(db_conn, machine_id, snapshot, reason)
                                log_event("cycle_dlq", machine_id=machine_id, cycle=cycle_num, reason=reason)
                        except (psycopg.Error, OSError) as db_exc:
                            if db_conn is not None and not db_conn.closed:
                                with contextlib.suppress(psycopg.Error, OSError):
                                    db_conn.close()
                            db_conn = None
                            async with buf_lock:
                                buf.enqueue(event_type, machine_id, snapshot, reason if not is_valid else None)
                                queued = buf.count()
                            log_event("db_offline_buffered", machine_id=machine_id, cycle=cycle_num, queued=queued, error=str(db_exc))

                    await asyncio.sleep(POLL_INTERVAL_S)
        except Exception as exc:  # noqa: BLE001
            log_event("opcua_error", machine_id=machine_id, error=str(exc))
            await asyncio.sleep(3.0)


async def run_ingestor() -> None:
    buf = StoreAndForwardBuffer(BUFFER_DB_PATH)
    buf_lock = asyncio.Lock()
    machines = parse_machines(MACHINES_CONFIG)
    log_event("fleet_poller_started", machines=[m[0] for m in machines])
    await asyncio.gather(*(poll_machine(mid, url, buf, buf_lock) for mid, url in machines))


if __name__ == "__main__":
    asyncio.run(run_ingestor())
