import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services" / "ingestor"))
from buffer import StoreAndForwardBuffer  # noqa: E402


def test_enqueue_peek_and_delete_fifo(tmp_path):
    buf = StoreAndForwardBuffer(str(tmp_path / "queue.db"))
    assert buf.count() == 0

    buf.enqueue("cycle", "IMM-01", {"cycle_counter": 10, "shot_weight_g": 42.5})
    buf.enqueue("dlq", "IMM-01", {"cycle_counter": 11, "shot_weight_g": -5.0}, reason="DATA_FAULT")
    assert buf.count() == 2

    batch = buf.peek_batch(limit=10)
    assert len(batch) == 2
    assert batch[0]["event_type"] == "cycle"
    assert batch[0]["payload"]["cycle_counter"] == 10
    assert batch[1]["event_type"] == "dlq"
    assert batch[1]["reason"] == "DATA_FAULT"

    buf.delete_ids([batch[0]["id"]])
    assert buf.count() == 1
    assert buf.peek_batch()[0]["payload"]["cycle_counter"] == 11
