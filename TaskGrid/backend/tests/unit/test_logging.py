"""Regression tests for structured backend logging."""

import json
import logging
import sys

from backend.main import JsonFormatter


def test_json_formatter_includes_exception_traceback():
    try:
        raise RuntimeError("metrics repository unavailable")
    except RuntimeError:
        record = logging.LogRecord(
            name="backend.main",
            level=logging.WARNING,
            pathname=__file__,
            lineno=1,
            msg="Monitoring snapshot failed",
            args=(),
            exc_info=sys.exc_info(),
        )

    payload = json.loads(JsonFormatter().format(record))

    assert payload["message"] == "Monitoring snapshot failed"
    assert "RuntimeError: metrics repository unavailable" in payload["exception"]
