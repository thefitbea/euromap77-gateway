import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "ingestor"))
from worker import validate_cycle  # noqa: E402


def _valid_payload():
    return {
        "cycle_counter": 42,
        "shot_weight_g": 42.5,
        "melt_temp_c": 235.0,
        "mold_temp_c": 55.0,
        "injection_pressure_bar": 1150.0,
        "cycle_time_s": 14.2,
        "machine_status": "RUNNING",
    }


def test_validate_cycle_accepts_valid_payload():
    ok, reason = validate_cycle(_valid_payload())
    assert ok is True and reason == ""


def test_validate_cycle_rejects_data_fault():
    payload = _valid_payload()
    payload["machine_status"] = "DATA_FAULT"
    ok, reason = validate_cycle(payload)
    assert ok is False and "DATA_FAULT" in reason


def test_validate_cycle_rejects_negative_shot_weight():
    payload = _valid_payload()
    payload["shot_weight_g"] = -5.0
    ok, reason = validate_cycle(payload)
    assert ok is False and "shot_weight_g" in reason
