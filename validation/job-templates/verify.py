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
    job = inventory(data["job.yaml"])
    pod = job["spec"]["template"]["spec"]
    stages = pod.get("initContainers", []) + pod["containers"]
    init, final = ([], "producer") if name == "replay" else (["quality", "rank"], "publish")
    require(job["apiVersion"] == "batch/v1" and job["kind"] == "Job" and job["spec"]["backoffLimit"] == 0
            and pod["restartPolicy"] == "Never"
            and [c["name"] for c in pod.get("initContainers", [])] == init
            and [c["name"] for c in pod["containers"]] == [final]
            and all(c["image"] == data["image"] for c in stages), "Unexpected Job template")
    check_execution(name, job)
    check_bindings(name, job["spec"]["template"])
    return data


class InventoryLoader(yaml.SafeLoader):
    """Fail closed on repeated names in local public settings and evidence."""
    def construct_mapping(self, node, deep=False):
        result = super().construct_mapping(node, deep=deep)
        require(len(result) == len(node.value), "Duplicate inventory key")
        return result


def inventory(raw):
    data = yaml.load(raw, Loader=InventoryLoader)
    require(isinstance(data, dict), "Expected inventory mapping")
    return data


def broker_set(value):
    require(isinstance(value, str), "missing Kafka brokers")
    hosts = [item.strip() for item in value.split(",")]
    for host in hosts:
        match = re.fullmatch(r"([A-Za-z0-9][A-Za-z0-9_.-]*|\[[0-9a-fA-F:]+\]):([0-9]{1,5})", host)
        require(match and 0 < int(match[2]) <= 65535, "invalid Kafka broker")
    return set(hosts)


def consumer_brokers():
    docs = yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(APPS / "redis-consumer")]))
    deployment, = [d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "redis-consumer"]
    consumer, = [c for c in deployment["spec"]["template"]["spec"]["containers"] if c["name"] == "redis-consumer"]
    for key in ("RUN_ID", "ACTION_TOPIC", "REFINED_TOPIC", "DATA06_REPLAY_SPEED"):
        item, = [e for e in consumer["env"] if e["name"] == key]
        ref = dict(name="nov-full-20261212-run", key=key)
        require(item == dict(name=key, valueFrom=dict(configMapKeyRef=ref)), "Unexpected consumer settings source")
    entry, = [e for e in consumer["env"] if e["name"] == "KAFKA_BOOTSTRAP_SERVERS"]
    return entry["value"]


def check_execution(name, job):
    spec = job["spec"]
    pod = spec["template"]["spec"]
    require(all(spec.get(key, 1) == 1 for key in ("parallelism", "completions"))
            and not spec.get("suspend") and pod.get("automountServiceAccountToken") is False,
            "Unsafe Job execution policy")
    if name == "replay":
        producer, = pod["containers"]
        require(producer.get("command") == ["python3", "-u", "-m", "reco.replay_parquet"]
                and producer.get("args") == [
                    "/input/events.parquet", "--kafka-bootstrap", "$(KAFKA_BOOTSTRAP_SERVERS)",
                    "--kafka-topic", "$(ACTION_TOPIC)", "--kafka-user-key", "--kafka-in-flight", "256"],
                "Unexpected replay command")
        return
    state, = [v for v in pod["volumes"] if v["name"] == "state"]
    require(state.get("persistentVolumeClaim") == {"claimName": "delta-state"}, "Unexpected batch PVC")
    for stage in pod["initContainers"] + pod["containers"]:
        require(not stage.get("command") and not stage.get("restartPolicy")
                and stage.get("args") == ["python3", "/opt/data09/run.py", stage["name"]],
                "Unexpected batch command")
        mounts = [m for m in stage["volumeMounts"] if m["name"] == "state" or m["mountPath"] == "/state"]
        require(mounts == [{"name": "state", "mountPath": "/state"}], "Unexpected batch state mount")


def check_bindings(name, template):
    pod = template["spec"]
    if name == "replay":
        producer, = pod["containers"]
        expected = {k: "redis-consumer-run" for k in ("RUN_ID", "ACTION_TOPIC", "DATA06_REPLAY_SPEED")}
        expected["KAFKA_BOOTSTRAP_SERVERS"] = "pipeline-config"
        require(not producer.get("envFrom") and len(producer["env"]) == len(expected)
                and all(dict(name=k, valueFrom=dict(configMapKeyRef=dict(name=v, key=k))) in producer["env"]
                        for k, v in expected.items()), "Unexpected replay input source")
        mount, = [m for m in producer["volumeMounts"] if m["name"] == "source"]
        volume, = [v for v in pod["volumes"] if v["name"] == "source"]
        require(mount.get("readOnly") is True and mount.get("mountPath") == "/input/events.parquet"
                and mount.get("subPathExpr") == "releases/$(RUN_ID)/workload.parquet"
                and volume.get("persistentVolumeClaim") == dict(claimName="delta-state", readOnly=True),
                "Unexpected replay workload source")
        return
    prefix = "day-close.team5.io/"
    annotations = template["metadata"]["annotations"]
    fields = {"DATA06_SILVER_DELTA_URI": dict(configMapKeyRef=dict(name="delta-storage", key="DATA06_SILVER_DELTA_URI"))}
    for key in ("RUN_ID", "UTC_DAY", "COMPLETION_FILE", "OCTOBER_PARQUET", "ATTEMPT", "REVISION"):
        annotation = prefix + key.lower().replace("_", "-")
        require(annotations.get(annotation) == ("1" if key in ("ATTEMPT", "REVISION") else ""),
                "Unexpected day-close preset")
        fields[key] = dict(fieldRef=dict(fieldPath=f"metadata.annotations['{annotation}']"))
    for stage in pod["initContainers"] + pod["containers"]:
        env = [e for e in stage["env"] if e["name"] in fields]
        require(len(env) == len(fields) and all(dict(name=k, valueFrom=v) in env for k, v in fields.items()),
                "Unexpected day-close input source")
        expected = [dict(secretRef=dict(name="fallback-publisher"))] if stage["name"] == "publish" else []
        require(stage.get("envFrom", []) == expected, "Unexpected publisher reference")


def check_replay_inputs(maps, approved_id):
    """Only public ConfigMap data, keyed by name. No default run selection."""
    brokers = maps.get("pipeline-config", {}).get("KAFKA_BOOTSTRAP_SERVERS")
    require(broker_set(brokers) == broker_set(consumer_brokers()), "Replay and consumer brokers differ")
    run = maps.get("redis-consumer-run", {})
    active = maps.get("nov-full-20261212-run", {})
    require(isinstance(approved_id, str) and re.fullmatch("[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", approved_id)
            and approved_id not in {"current", "base"} and run.get("RUN_ID") == approved_id
            and maps.get("airflow-training", {}).get("REPLAY_RUN_ID") == approved_id, "Unexpected replay ID")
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
    require(set(evidence) <= {"replay_run_id", "release_template", "spark_publisher", "workload_path", "online_redis_secret",
                              "delta_state_phase", "configmaps", "secret_keys"}, "Unexpected evidence")
    require(evidence["replay_run_id"] == approved_id, "Evidence replay ID differs")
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
    spark = evidence.get("spark_publisher", False)
    require(type(spark) is bool, "invalid spark_publisher evidence")
    if not spark:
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
            check_replay_inputs(inventory(args.inputs.read_bytes()), args.run_id)
            if args.evidence:
                check_dependencies(inventory(args.evidence.read_bytes()), args.run_id, batch_image)
        except (OSError, subprocess.SubprocessError, yaml.YAMLError, AttributeError, TypeError, ValueError, KeyError, OverflowError):
            parser.error("Replay blocked: check public settings and dependency inventory")
        print("Replay inputs match; no Job submitted")
        print("Local dependency evidence checked" if args.evidence else "External dependencies NOT checked")
