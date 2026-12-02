# Smoke test for tools/merge_perf_results.py (PYTHON-6301).
#
# The Evergreen runbook's merge step uses this tool on the swapped-order
# run pairs; this pins the schema (perf_test.py's OUTPUT_FILE format) and
# the mean-merging behavior. Run directly:
#
#     .venv/bin/python -m pytest tools/test_merge_perf_results.py -q

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).parent

pytestmark = pytest.mark.default


def _result(name: str, value: float) -> dict:
    return {
        "info": {"test_name": name, "args": {"threads": 1}},
        "metrics": [
            {
                "name": "megabytes_per_sec",
                "type": "MEDIAN",
                "value": value,
                "metadata": {
                    "improvement_direction": "up",
                    "measurement_unit": "megabytes_per_second",
                },
            }
        ],
    }


def test_merge_swapped_order_pair(tmp_path):
    a = tmp_path / "a.json"
    b = tmp_path / "b.json"
    out = tmp_path / "merged.json"
    a.write_text(json.dumps([_result("InsertOne", 10.0), _result("FindOne", 50.0)]))
    b.write_text(json.dumps([_result("FindOne", 60.0), _result("InsertOne", 20.0)]))

    subprocess.run(
        [
            sys.executable,
            str(HERE / "merge_perf_results.py"),
            str(a),
            str(b),
            str(out),
        ],
        check=True,
    )

    merged = {entry["info"]["test_name"]: entry for entry in json.loads(out.read_text())}
    assert merged["InsertOne"]["metrics"][0]["value"] == 15.0
    assert merged["FindOne"]["metrics"][0]["value"] == 55.0
    # The carried-through metadata survives.
    assert (
        merged["InsertOne"]["metrics"][0]["metadata"]["measurement_unit"] == "megabytes_per_second"
    )
