import json
import sqlite3
from pathlib import Path
from typing import Any


class StoreAndForwardBuffer:
    """Disk-backed FIFO queue for zero-data-loss telemetry during DB outages."""

    def __init__(self, db_path: str = "/tmp/euromap77_buffer.db") -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.db_path)

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_type TEXT NOT NULL,
                    machine_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    reason TEXT
                )
                """
            )

    def enqueue(
        self,
        event_type: str,
        machine_id: str,
        payload: dict[str, Any],
        reason: str | None = None,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO pending_events (event_type, machine_id, payload_json, reason)
                VALUES (?, ?, ?, ?)
                """,
                (event_type, machine_id, json.dumps(payload), reason),
            )

    def peek_batch(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT id, event_type, machine_id, payload_json, reason
                FROM pending_events
                ORDER BY id ASC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [
            {
                "id": row[0],
                "event_type": row[1],
                "machine_id": row[2],
                "payload": json.loads(row[3]),
                "reason": row[4],
            }
            for row in rows
        ]

    def delete_ids(self, ids: list[int]) -> None:
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        with self._connect() as conn:
            conn.execute(f"DELETE FROM pending_events WHERE id IN ({placeholders})", ids)

    def count(self) -> int:
        with self._connect() as conn:
            return conn.execute("SELECT COUNT(*) FROM pending_events").fetchone()[0]
