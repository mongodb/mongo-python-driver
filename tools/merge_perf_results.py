"""Merge swapped-order benchmark run pairs to per-benchmark means.

Adapted from the merge snippet in .evergreen/scripts/bson_codec_compare.sh
for the PYTHON-6301 full runs: each arm ran twice in alternation (base,
native, native, base) and each benchmark's throughput value merges to the
mean of its two runs, cancelling thermal drift over the window.
"""

from __future__ import annotations

import copy
import json


def merge(paths, out):
    values = {}
    for path in paths:
        with open(path) as fid:
            for result in json.load(fid):
                name = result["info"]["test_name"]
                values.setdefault(name, []).append(result)
    merged = []
    for _, results in sorted(values.items()):
        # Carry the first run's entry through unchanged (info, args,
        # improvement_direction, measurement_unit — perf_test.py's schema)
        # and replace only the throughput value with the mean of the runs.
        # "type" keeps the per-run aggregation label for schema compatibility.
        entry = copy.deepcopy(results[0])
        idx = next(i for i, m in enumerate(entry["metrics"]) if m["name"] == "megabytes_per_sec")
        entry["metrics"][idx]["value"] = sum(r["metrics"][idx]["value"] for r in results) / len(
            results
        )
        merged.append(entry)
    with open(out, "w") as fid:
        fid.write(json.dumps(merged, indent=4))


if __name__ == "__main__":
    import sys

    *paths, out = sys.argv[1:]
    merge(paths, out)
