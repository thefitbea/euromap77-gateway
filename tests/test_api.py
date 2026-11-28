import sys
from pathlib import Path
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "api"))
import main  # noqa: E402


def _mock_pool(fetchone_values=None, fetchall_value=None):
    cur = MagicMock()
    if fetchone_values is not None:
        cur.fetchone.side_effect = fetchone_values
    if fetchall_value is not None:
        cur.fetchall.return_value = fetchall_value
    cur.__enter__.return_value = cur

    conn = MagicMock()
    conn.cursor.return_value = cur
    conn.__enter__.return_value = conn

    pool = MagicMock()
    pool.connection.return_value = conn
    return pool


def test_health_endpoint(monkeypatch):
    monkeypatch.setattr(main, "pool", _mock_pool())
    client = TestClient(main.app)
    res = client.get("/health")
    assert res.status_code == 200
    assert res.json() == {"status": "ok", "database": "reachable"}


def test_machine_summary_calculates_quality_pct(monkeypatch):
    stats_row = {
        "total_cycles": 10,
        "good_cycles": 9,
        "alarm_cycles": 1,
        "avg_shot_weight_g": 42.5,
        "avg_melt_temp_c": 235.0,
        "avg_mold_temp_c": 55.0,
        "avg_pressure_bar": 1150.0,
        "avg_cycle_time_s": 14.2,
    }
    dlq_row = {"dlq_count": 2}
    monkeypatch.setattr(main, "pool", _mock_pool(fetchone_values=[stats_row, dlq_row]))
    client = TestClient(main.app)
    res = client.get("/machines/IMM-01/summary")
    assert res.status_code == 200
    body = res.json()
    assert body["quality_pct"] == 90.0
    assert body["dlq_count"] == 2
    assert body["avg_shot_weight_g"] == 42.5


def test_recent_cycles_schema(monkeypatch):
    rows = [
        {
            "cycle_counter": 101,
            "machine_status": "RUNNING",
            "shot_weight_g": 42.3,
            "melt_temp_c": 234.5,
            "mold_temp_c": 54.8,
            "injection_pressure_bar": 1142.0,
            "cycle_time_s": 14.1,
            "is_alarm": False,
        }
    ]
    monkeypatch.setattr(main, "pool", _mock_pool(fetchall_value=rows))
    client = TestClient(main.app)
    res = client.get("/machines/IMM-01/cycles?limit=5")
    assert res.status_code == 200
    assert len(res.json()) == 1
    assert res.json()[0]["cycle_counter"] == 101
