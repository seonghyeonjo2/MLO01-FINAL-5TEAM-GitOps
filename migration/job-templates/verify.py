"""Offline only. Render two release ConfigMaps; never submit the embedded Jobs."""
import argparse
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
    require(maps.get("pipeline-config", {}).get("KAFKA_BOOTSTRAP_SERVERS"),
            "Missing pipeline-config Kafka brokers")
    run = maps.get("redis-consumer-run", {})
    active = maps.get("nov-full-20261212-run", {})
    require(re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", approved_id)
            and run.get("RUN_ID") == approved_id, "Unexpected replay ID")
    for key in ("RUN_ID", "ACTION_TOPIC", "REFINED_TOPIC", "DATA06_REPLAY_SPEED"):
        require(run.get(key) and run[key] == active.get(key), "Replay settings differ: " + key)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--inputs", type=Path, help="Local YAML with public ConfigMap data by name")
    parser.add_argument("--run-id")
    args = parser.parse_args()
    if (args.inputs is None) != (args.run_id is None):
        parser.error("Provide both --inputs and --run-id")
    for role in ROLES:
        release(role)
        print(role, "template only OK")

    if args.inputs is not None:
        try:
            check_replay_inputs(yaml.safe_load(args.inputs.read_bytes()), args.run_id)
        except (OSError, yaml.YAMLError, AttributeError, TypeError, ValueError):
            parser.error("Replay blocked: check brokers, run ID, topics and replay speed")
        print("Replay inputs match; no Job submitted")
