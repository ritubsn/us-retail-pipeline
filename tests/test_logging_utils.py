import json
from pathlib import Path

from common.logging_utils import LogContext, configure_json_logger, emit_event


def test_emit_event_writes_jsonl(tmp_path: Path) -> None:
    logger = configure_json_logger("test_logger", log_dir=tmp_path)

    context = LogContext(
        pipeline="pipe",
        component="spark",
        task="task1",
        run_id="run-123",
    )

    payload = emit_event(
        logger,
        event="unit_test_event",
        status="completed",
        context=context,
        message="hello",
        row_count=10,
    )

    log_file = tmp_path / "test_logger.jsonl"

    # File should exist
    assert log_file.exists()

    # Read file
    lines = log_file.read_text().strip().splitlines()
    assert len(lines) > 0

    # Parse last record
    record = json.loads(lines[-1])

    # Core fields
    assert record["event"] == "unit_test_event"
    assert record["status"] == "completed"
    assert record["message"] == "hello"

    # Context fields
    assert record["pipeline"] == "pipe"
    assert record["component"] == "spark"
    assert record["task"] == "task1"
    assert record["run_id"] == "run-123"

    # Extra payload
    assert record["row_count"] == 10

    # Ensure timestamp exists
    assert "timestamp" in record

    # Validate payload return matches record
    assert payload["task"] == "task1"
    assert payload["event"] == "unit_test_event"


def test_emit_event_appends_lines(tmp_path: Path) -> None:
    logger = configure_json_logger("test_logger", log_dir=tmp_path)

    context = LogContext(
        pipeline="pipe",
        component="spark",
        task="task1",
        run_id="run-123",
    )

    # Emit twice
    emit_event(logger, event="event1", status="ok", context=context)
    emit_event(logger, event="event2", status="ok", context=context)

    log_file = tmp_path / "test_logger.jsonl"
    lines = log_file.read_text().strip().splitlines()

    # Should have at least 2 lines
    assert len(lines) >= 2

    last_record = json.loads(lines[-1])
    assert last_record["event"] == "event2"