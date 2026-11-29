import sys
from pathlib import Path
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "api"))
import main


def _mock_pool(fetchone_values=None, fetchall_values=None):
    cur = MagicMock()
    if fetchone_values is not None:
        cur.fetchone.side_effect = fetchone_values
    if fetchall_values is not None:
        cur.fetchall.return_value = fetchall_values
    cur.__enter__.return_value = cur

    conn = MagicMock()
    conn.cursor.return_value = cur
    conn.__enter__.return_value = conn

    pool = MagicMock()
    pool.connection.return_value = conn
    return pool


def test_health(monkeypatch):
    monkeypatch.setattr(main, "pool", _mock_pool())
    client = TestClient(main.app)
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "database": "reachable"}


def test_list_machines(monkeypatch):
    monkeypatch.setattr(main, "pool", _mock_pool(fetchall_values=[("IMM-01",), ("IMM-02",), ("IMM-03",)]))
    client = TestClient(main.app)
    resp = client.get("/machines")
    assert resp.status_code == 200
    assert resp.json() == ["IMM-01", "IMM-02", "IMM-03"]


def test_machine_summary_oee_and_spc(monkeypatch):
    stats_row = {
        "total_cycles": 100,
        "good_cycles": 90,
        "alarm_cycles": 10,
        "avg_shot_weight_g": 42.5,
        "avg_melt_temp_c": 235.0,
        "avg_mold_temp_c": 55.0,
        "avg_pressure_bar": 1150.0,
        "avg_cycle_time_s": 14.0,
    }
    dlq_row = {"dlq_count": 0}
    spc_row = {"spc_mean_g": 42.5, "spc_stddev_g": 0.2}
    monkeypatch.setattr(main, "pool", _mock_pool(fetchone_values=[stats_row, dlq_row, spc_row]))

    client = TestClient(main.app)
    resp = client.get("/machines/IMM-01/summary")
    assert resp.status_code == 200
    data = resp.json()
    assert data["availability_pct"] == 100.0
    assert data["performance_pct"] == 100.0
    assert data["quality_pct"] == 90.0
    assert data["oee_pct"] == 90.0
    assert data["spc_ucl_g"] == 43.1
    assert data["spc_lcl_g"] == 41.9


def test_metrics_endpoint(monkeypatch):
    cur = MagicMock()
    cur.fetchall.side_effect = [[("IMM-01", 42)], [("IMM-01", 3)]]
    cur.__enter__.return_value = cur
    conn = MagicMock()
    conn.cursor.return_value = cur
    conn.__enter__.return_value = conn
    pool = MagicMock()
    pool.connection.return_value = conn

    monkeypatch.setattr(main, "pool", pool)
    client = TestClient(main.app)
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert "euromap77_machine_cycles_total" in resp.text
    assert "euromap77_machine_dlq_total" in resp.text


def test_clear_dlq(monkeypatch):
    cur = MagicMock()
    cur.rowcount = 5
    cur.__enter__.return_value = cur
    conn = MagicMock()
    conn.cursor.return_value = cur
    conn.__enter__.return_value = conn
    pool = MagicMock()
    pool.connection.return_value = conn

    monkeypatch.setattr(main, "pool", pool)
    client = TestClient(main.app)
    resp = client.delete("/machines/IMM-03/dlq")
    assert resp.status_code == 200
    assert resp.json() == {"machine_id": "IMM-03", "deleted": 5}


def test_export_csv(monkeypatch):
    cur = MagicMock()
    cur.fetchmany.side_effect = [
        [(10, "RUNNING", 42.5, 235.0, 55.0, 1150.0, 14.1, False)],
        [],
    ]
    cur.__enter__.return_value = cur
    conn = MagicMock()
    conn.cursor.return_value = cur
    conn.__enter__.return_value = conn
    pool = MagicMock()
    pool.connection.return_value = conn

    monkeypatch.setattr(main, "pool", pool)
    client = TestClient(main.app)
    resp = client.get("/machines/IMM-01/export.csv")
    assert resp.status_code == 200
    assert "text/csv" in resp.headers["content-type"]
    assert "cycle_counter,machine_status,shot_weight_g" in resp.text
    assert "10,RUNNING,42.5" in resp.text
