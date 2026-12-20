"""Offline only. Render two release ConfigMaps; never submit the embedded Jobs."""
import argparse
import math
from pathlib import Path
import re
import subprocess

import yaml


APPS = Path(__file__).resolve().parents[2] / "apps"
ROLES = {"replay": r"data06-sha-[a-f0-9]{7}",
         "day-close": r"daily-batch-(?:v[0-9]+|sha-[a-f0-9]{7})"}


def require(valid, message):
    if not valid:
        raise ValueError(message)


def release(name, apps=APPS):
    cmd = ["kubectl", "kustomize", str(apps / name)]
    docs = list(yaml.safe_load_all(subprocess.check_output(cmd)))
    require(len(docs) == 1 and docs[0]["apiVersion"] == "v1" and docs[0]["kind"] == "ConfigMap"
            and docs[0]["metadata"].get("namespace", "default") == "default"
            and docs[0]["metadata"]["name"] == name + "-template",
            "Only one named ConfigMap is allowed")
    data = docs[0]["data"]
    require(set(data) == {"image", "job.yaml"}, "Unexpected release data")
    require(re.fullmatch("seonghyeonjo2/final-project:" + ROLES[name]
                         + r"@sha256:[0-9a-f]{64}", data["image"]), "Invalid image")
    job = yaml.safe_load(data["job.yaml"])
    pod = job["spec"]["template"]["spec"]
    stages = pod.get("initContainers", []) + pod["containers"]
    init, final = ([], "producer") if name == "replay" else (["quality", "rank"], "publish")
    require(job["apiVersion"] == "batch/v1" and job["kind"] == "Job" and job["spec"]["backoffLimit"] == 0
            and pod["restartPolicy"] == "Never"
            and [c["name"] for c in pod.get("initContainers", [])] == init
            and [c["name"] for c in pod["containers"]] == [final]
            and all(c["image"] == data["image"] for c in stages), "Unexpected Job template")
    return data


def check_replay_inputs(maps, approved_id):
    """Only public ConfigMap data, keyed by name. No default run selection."""
    brokers = maps.get("pipeline-config", {}).get("KAFKA_BOOTSTRAP_SERVERS")
    require(isinstance(brokers, str) and brokers.strip(),
            "Missing pipeline-config Kafka brokers")
    run = maps.get("redis-consumer-run", {})
    active = maps.get("nov-full-20261212-run", {})
    require(re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", approved_id)
            and run.get("RUN_ID") == approved_id, "Unexpected replay ID")
    for key in ("RUN_ID", "ACTION_TOPIC", "REFINED_TOPIC", "DATA06_REPLAY_SPEED"):
        require(isinstance(run.get(key), str) and run[key].strip() and run[key] == active.get(key),
                "Replay settings differ: " + key)
    require(run["ACTION_TOPIC"] != run["REFINED_TOPIC"] and all(
        re.fullmatch(r"[A-Za-z0-9_.-]{1,249}", run[k]) and run[k] not in (".", "..")
        for k in ("ACTION_TOPIC", "REFINED_TOPIC")), "Invalid replay topics")
    speed = float(run["DATA06_REPLAY_SPEED"])
    # replay_parquet uses the default retention when speed is supplied through this template.
    require(math.isfinite(speed) and speed > 0 and 10800 / speed > 600, "Unsafe replay speed")


def check_dependencies(evidence, approved_id, image):
    """Local names and key lists only. No Secret contents or Kubernetes calls."""
    require(evidence["replay_run_id"] == approved_id, "Airflow replay ID differs")
    require(evidence["release_template"] is True, "Missing effective --release-template")
    require(evidence["delta_state_phase"] == "Bound", "Missing bound delta-state")
    require(evidence["workload_path"] == f"releases/{approved_id}/workload.parquet",
            "Wrong replay workload")
    required = {
        "configmaps": {
            "delta-storage": {"DATA06_SILVER_DELTA_URI", "core-site.xml"},
        },
        "secret_keys": {
            "team5-dockerhub": {".dockerconfigjson"},
            "delta-rustfs-credentials": {"rustfs-spark.jceks"},
        },
    }
    if not re.fullmatch(r"seonghyeonjo2/final-project:daily-batch-sha-[0-9a-f]{7}@sha256:[0-9a-f]{64}", image):
        required["configmaps"]["day-batch-redis-14e677942425"] = {
            "run.py", "boundary_coverage.py", "boundary_evidence.py",
            "boundary_publish.py", "online_commit.py", "daily_interest.py"}
    # GitOps checks this reference even when the generated Spark publisher omits it.
    required["secret_keys"]["fallback-publisher"] = {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"}
    redis = evidence["online_redis_secret"]
    require(isinstance(redis, str) and re.fullmatch("[a-z0-9][a-z0-9.-]*", redis), "Invalid Redis reference")
    required["secret_keys"].setdefault(redis, set()).add("REDIS_URL")
    for section, objects in required.items():
        for name, keys in objects.items():
            found = evidence[section].get(name)
            require(type(found) is list and all(isinstance(k, str) for k in found)
                    and keys <= set(found), "Missing external resource or required key")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--inputs", type=Path, help="Local YAML with public ConfigMap data by name")
    parser.add_argument("--run-id")
    parser.add_argument("--evidence", type=Path, help="Optional local dependency inventory, key names only")
    args = parser.parse_args()
    if args.evidence and args.inputs is None:
        parser.error("Evidence requires replay inputs and an approved ID")
    if (args.inputs is None) != (args.run_id is None):
        parser.error("Provide both --inputs and --run-id")
    for role in ROLES:
        rendered = release(role)
        if role == "day-close":
            batch_image = rendered["image"]
        print(role, "template only OK")

    if args.inputs is not None:
        try:
            check_replay_inputs(yaml.safe_load(args.inputs.read_bytes()), args.run_id)
            if args.evidence:
                check_dependencies(yaml.safe_load(args.evidence.read_bytes()), args.run_id, batch_image)
        except (OSError, yaml.YAMLError, AttributeError, TypeError, ValueError, KeyError, OverflowError):
            parser.error("Replay blocked: check public settings and dependency inventory")
        print("Replay inputs match; no Job submitted")
        print("Local dependency evidence checked" if args.evidence else "External dependencies NOT checked")
