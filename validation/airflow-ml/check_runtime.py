"""Offline preflight for a selected airflow-training data mapping. Never print its values."""
import json
from pathlib import Path
import re
import sys

from verify import COMMIT, OUTPUT, require


def validate(data, schedule):
    require(isinstance(data, dict) and all(isinstance(v, str) for v in data.values()),
            "Expected ConfigMap data strings")
    require(not {COMMIT, OUTPUT}.intersection(data), "Runtime overrides managed fields")
    require(data.get("ML_REQUIRE_CUTOFF_MANIFESTS") == "1", "Cutoff manifests required")
    require(data.get("MLFLOW_EXPERIMENT_ID", "").strip(), "Missing MLflow experiment")
    for path, digest in (("ML_RECOMMENDATION_INPUT_MANIFEST", "ML_RECOMMENDATION_INPUT_SHA256"),
                         ("ML_CONVERSION_RUN_SPEC", "ML_CONVERSION_SPEC_SHA256")):
        if path in data or digest in data:
            require(data.get(path, "").strip() and re.fullmatch("[0-9a-f]{64}", data.get(digest, "")),
                    "Incomplete fixed input pair")
    return schedule.from_env(data)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python check_runtime.py <Encore checkout> < selected-fields.json")
    sys.path.insert(0, str(Path(sys.argv[1]).resolve()))
    from mlops.replay_clock import ReplaySchedule
    try:
        validate(json.load(sys.stdin), ReplaySchedule)
    except (ValueError, TypeError, KeyError, OverflowError, OSError):
        sys.exit("Blocked: check replay schedule, managed overrides, experiment and manifest pairs.")
    print("Offline runtime fields OK. No file contents, external services or active runs verified.")
