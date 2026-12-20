"""Offline check of a proposed Airflow release. No Kubernetes API calls."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

import yaml


HERE = Path(__file__).resolve().parent
APP = HERE.parents[1] / "apps" / "airflow"
CONFIG = "airflow-config"
EXECUTOR = "airflow-executor"
TEMPLATE = "pod_template_file.yaml"
COMMIT = "ML_TRAINING_GIT_COMMIT"
RELEASE = "airflow-worker-release"
IMAGE = re.compile(r"seonghyeonjo2/final-project:ml-train-sha-([0-9a-f]{40})@sha256:[0-9a-f]{64}")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def config_maps(docs):
    maps = {}
    for doc in docs:
        if doc["kind"] != "ConfigMap":
            continue
        meta = doc["metadata"]
        name = meta["name"]
        require(name not in maps and meta.get("namespace", "default") == "default",
                "Unexpected namespace or duplicate ConfigMap")
        require(not doc.get("binaryData") and not doc.get("immutable"), "Unsupported ConfigMap")
        maps[name] = doc["data"]
    return maps


def pair(release):
    match = IMAGE.fullmatch(release["image"])
    require(match and match[1] == release["gitCommit"], "Invalid image, digest or commit")


def update(pod, release):
    spec = pod["spec"]
    base = spec["containers"][0]
    require(pod["kind"] == "Pod" and base["name"] == "base"
            and sum(c["name"] == "base" for c in spec["containers"]) == 1,
            "Expected a single base container in first position")
    entries = [e for e in base["env"] if e["name"] == COMMIT]
    require(len(entries) == 1 and set(entries[0]) == {"name", "value"}, "Invalid commit env")
    base["image"] = release["image"]
    entries[0]["value"] = release["gitCommit"]


OUTPUT = "ML_RETRAINING_OUTPUT_ROOT"
ROOT_DIR = "/opt/airflow/shared/retraining"
LEGACY = ROOT_DIR + "/retries/rehearsal-ml-20261210-correction-20261209"


def verify(inputs, app=APP, *, migrate_root=False):
    require(set(inputs) == {CONFIG, EXECUTOR} and set(inputs[EXECUTOR]) == {TEMPLATE},
            "Expected only airflow-config and airflow-executor")
    require(inputs[CONFIG].get("ML_RETRAINING_OUTPUT_ROOT") and COMMIT in inputs[CONFIG],
            "Missing training output root or commit")
    require(inputs[CONFIG][OUTPUT] == (LEGACY if migrate_root else ROOT_DIR),
            "Output root change requires a separate cutover check")
    release = yaml.safe_load((app / "worker-release.yaml").read_bytes())["data"]
    pair(release)
    expected = yaml.safe_load(inputs[EXECUTOR][TEMPLATE])
    update(expected, release)
    project_dags(expected["spec"])
    proc = subprocess.run(["kubectl", "kustomize", str(app)], capture_output=True, check=True)
    rendered = config_maps(yaml.safe_load_all(proc.stdout))
    require(set(rendered) == {CONFIG, EXECUTOR, RELEASE, "airflow-control-config", "airflow-managed-dags"},
            "Unexpected ConfigMap ownership")
    require(rendered[RELEASE] == release and rendered[CONFIG] == {**inputs[CONFIG], OUTPUT: ROOT_DIR, COMMIT: release["gitCommit"]},
            "Unexpected Airflow config change")
    require(set(rendered[EXECUTOR]) == {TEMPLATE} and
            yaml.safe_load(rendered[EXECUTOR][TEMPLATE]) == expected,
            "Unexpected worker template change")
    return rendered


def project_dags(spec):
    volume, = [v for v in spec["volumes"] if v["name"] == "dags"]
    keys = (".airflowignore", "common_model_retraining_283_1218.py",
            "replay_automation_283_1218.py", "training-worker-283.yaml")
    managed = ("common_model_retraining.py", "replay_automation.py", "rustfs_d_backup_daily.py")
    sources = [{"configMap": {"name": "airflow-dag", "items": [{"key": k, "path": k} for k in keys]}},
               {"configMap": {"name": "airflow-managed-dags", "items": [{"key": k, "path": k} for k in managed]}}]
    if volume.get("configMap") == {"name": "airflow-dag"}:
        del volume["configMap"]
        volume["projected"] = {"sources": sources}
    require(volume == {"name": "dags", "projected": {"sources": sources}}, "Unexpected DAG projection")


def check_snapshot(inputs):
    # Historical 11-3 fingerprints detect drift only, they do not authorize deployment.
    observed = {name: {k: hashlib.sha256(json.dumps(v, sort_keys=True).encode()).hexdigest()[:12]
                       for k, v in data.items()} for name, data in inputs.items()}
    require(observed == json.loads((HERE / "baseline.json").read_bytes()), "11-3 snapshot mismatch")


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[2] != "--compare-cutover":
        sys.exit("Usage: python verify.py <11-3-two-configmaps.yaml> --compare-cutover")
    try:
        documents = list(yaml.safe_load_all(Path(sys.argv[1]).read_bytes()))
        require(len(documents) == 2, "Expected two documents")
        inputs = config_maps(documents)
        check_snapshot(inputs)
        verify(inputs, migrate_root=True)
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError,
            yaml.YAMLError, subprocess.SubprocessError):
        sys.exit("Blocked: check local snapshot, release and Kustomize inputs.")
    print("Offline 11-3 comparison only: output root changes. Check old runs and inputs before cutover.")
