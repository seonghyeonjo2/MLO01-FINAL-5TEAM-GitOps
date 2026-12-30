"""Offline preflight for a selected airflow-training data mapping. Never print its values."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path, PurePosixPath
import re
import sys

from verify import COMMIT, OUTPUT, require


REPLAY_FIELDS = ("REPLAY_RUN_ID", "REPLAY_FIRST_CUTOFF_UTC", "REPLAY_INTERVAL_HOURS")


MATERIALS = "ML_REPLAY_MATERIALS_PATH"
CHECKSUM = "ML_REPLAY_MATERIALS_SHA256"
MARKER = "ML_REPLAY_MATERIALS_SHA256_PATH"
HANDOFF_KEYS = {MATERIALS, CHECKSUM, MARKER}
MATERIAL_KEYS = HANDOFF_KEYS | {"TRAINING_SOURCE", "ML_REPLAY_COLLECT_CONFIG", "ML_REPLAY_AUTO_EXPORT", "ML_REPLAY_CATALOG_ROOT",
                               "ML_REPLAY_DATA_PATH", "ML_REPLAY_POLICY_PATH"}
SHARED = PurePosixPath("/opt/airflow/shared")
HISTORY_RUN = "nov-full-20261212"
HISTORY_PATH = str(SHARED / "retraining" / "input" / HISTORY_RUN)


MULTI_NAMESPACE = "AIRFLOW__KUBERNETES_EXECUTOR__MULTI_NAMESPACE_MODE"
EXECUTOR_KEYS = {"AIRFLOW__CORE__EXECUTOR", "AIRFLOW__KUBERNETES_EXECUTOR__POD_TEMPLATE_FILE"}


class MissingReplayFields(ValueError):
    """Only expected field names may appear in the diagnostic."""


def unique_fields(pairs):
    data = dict(pairs)
    require(len(data) == len(pairs), "Duplicate runtime key")
    return data


def material_path(value, root):
    """Check only the lexical container path. Never read the worker's files on the host."""
    path = PurePosixPath(value)
    require(root in path.parents and ".." not in path.parts and "\\" not in value
            and value.isprintable() and str(path) == value == value.strip(), "Invalid replay materials path")
    return path


def export_valid(data, run):
    flag = data.get('ML_REPLAY_AUTO_EXPORT', '0')
    history = data.get("TRAINING_SOURCE")
    if history and (history != HISTORY_PATH or run == HISTORY_RUN or not data.get("ML_REPLAY_COLLECT_CONFIG")):
        return False
    if 'ML_REPLAY_COLLECT_CONFIG' in data:
        plan = f'/opt/airflow/shared/retraining/plans/{run}.json'
        if flag != '1' or data['ML_REPLAY_COLLECT_CONFIG'] != plan:
            return False
    if flag == '0':
        return True
    root = f'/opt/airflow/shared/retraining/exports/{run}'
    paths = {f'{root}/_ml/{run}/{hour}/materials.json' for hour in ('00', 'HH')}
    source = data.get(MATERIALS)
    return (flag == '1' and data.get('ML_REPLAY_CATALOG_ROOT') == root
            and source in paths and data.get(MARKER) == source + '.sha256'
            and 'ML_REPLAY_DATA_PATH' not in data and 'ML_REPLAY_POLICY_PATH' not in data)


def validate_materials(data, schedule):
    require(export_valid(data, schedule.run), "Invalid per-run export or material paths")
    if HANDOFF_KEYS.isdisjoint(data):
        return
    require(schedule.first == datetime(2019, 11, 27, tzinfo=timezone.utc)
            and schedule.interval == timedelta(hours=6), "Unexpected scheduled replay window")
    require((CHECKSUM in data) != (MARKER in data), "Expected exactly one materials checksum source")
    # cutoff_inputs._mount can widen the root only with both fixed input paths.
    root = SHARED / "retraining"
    fixed = [data.get(k) for k in ("ML_CONVERSION_RUN_SPEC", "ML_RECOMMENDATION_INPUT_MANIFEST")]
    if all(fixed):
        paths = [material_path(value, SHARED) for value in fixed]
        if any(root not in path.parents for path in paths):
            root = SHARED
    source = material_path(data.get(MATERIALS, ""), root)
    if CHECKSUM in data:
        require(re.fullmatch("[0-9a-f]{64}", data[CHECKSUM]), "Invalid materials checksum")
    else:
        marker = material_path(data[MARKER], root)
        require(not marker.is_relative_to(source) and not source.is_relative_to(marker),
                "Expected separate materials and checksum files")


def validate(data, schedule):
    require(isinstance(data, dict) and all(isinstance(v, str) for v in data.values()),
            "Expected ConfigMap data strings")
    missing = [k for k in REPLAY_FIELDS if not data.get(k, "").strip()]
    if missing:
        raise MissingReplayFields(", ".join(missing))
    require(not {COMMIT, OUTPUT, "ML_EXPECTED_TRAINING_SOURCE", "ML_EXPECTED_COLLECT_CONFIG",
                 *EXECUTOR_KEYS}.intersection(data)
            and not any(k.startswith(MULTI_NAMESPACE) for k in data), "Runtime overrides managed fields")
    require(data.get("ML_REQUIRE_CUTOFF_MANIFESTS") == "1", "Cutoff manifests required")
    require(data.get("MLFLOW_EXPERIMENT_ID", "").strip(), "Missing MLflow experiment")
    for path, digest in (("ML_RECOMMENDATION_INPUT_MANIFEST", "ML_RECOMMENDATION_INPUT_SHA256"),
                         ("ML_CONVERSION_RUN_SPEC", "ML_CONVERSION_SPEC_SHA256")):
        if path in data or digest in data:
            require(data.get(path, "").strip() and re.fullmatch("[0-9a-f]{64}", data.get(digest, "")),
                    "Incomplete fixed input pair")
    parsed = schedule.from_env(data)
    run = parsed.run
    require(run not in ("base", "current") and not run.startswith("-") and not run.endswith("-"),
            "Invalid replay Job namespace")
    validate_materials(data, parsed)
    return parsed


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python check_runtime.py <Encore checkout> < selected-fields.json")
    sys.path.insert(0, str(Path(sys.argv[1]).resolve()))
    from mlops.replay_clock import ReplaySchedule
    try:
        data = json.load(sys.stdin, object_pairs_hook=unique_fields)
        validate(data, ReplaySchedule)
    except MissingReplayFields as exc:
        sys.exit(f"Blocked: missing replay fields: {exc}")
    except (ValueError, TypeError, KeyError, OverflowError, OSError):
        sys.exit("Blocked: check duplicate keys, replay schedule, managed overrides, experiment, manifest pairs and replay materials.")
    print("Offline runtime fields OK. No file contents, external services or active runs verified.")
