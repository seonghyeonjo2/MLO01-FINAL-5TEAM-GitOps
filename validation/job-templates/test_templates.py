"""Run with the trusted, local Encore source checkout as the sole argument."""
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import yaml

from verify import check_dependencies, APPS, check_replay_inputs, release, check_bindings, consumer_brokers, inventory


def load(path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Templates(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.current = {name: release(name) for name in ("replay", "day-close")}
        cls.settings = dict(RUN_ID="offline-01", ACTION_TOPIC="fake-in", REFINED_TOPIC="fake-out",
                       DATA06_REPLAY_SPEED="1")

    def setUp(self):
        self.enterContext(patch("verify.consumer_brokers", return_value="offline.invalid:9092"))

    def test_source_contract(self):
        for name, data in self.current.items():
            original = yaml.safe_load((APPS / name / "job.yaml.txt").read_bytes())
            spec = original["spec"]["template"]["spec"]
            for c in spec.get("initContainers", []) + spec["containers"]:
                c["image"] = data["image"]
            self.assertEqual(yaml.safe_load(data["job.yaml"]), original)

    def test_preflight(self):
        maps = {"redis-consumer-run": self.settings, "offline-01-run": self.settings.copy()}
        with self.assertRaises(ValueError):
            check_replay_inputs(maps, "offline-01")
        maps["pipeline-config"] = {"KAFKA_BOOTSTRAP_SERVERS": "offline.invalid:9092"}
        with self.assertRaises(ValueError):
            check_replay_inputs(maps, "offline-01")
        maps["airflow-training"] = {"REPLAY_RUN_ID": "offline-01"}
        check_replay_inputs(maps, "offline-01")
        with self.assertRaises(ValueError):
            check_replay_inputs({**maps, "offline-01-run": {}, "nov-full-20261212-run": self.settings}, "offline-01")
        for key in self.settings:
            maps["offline-01-run"] = {**self.settings, key: "different"}
            with self.assertRaises(ValueError):
                check_replay_inputs(maps, "offline-01")

    def test_real_consumer_render_and_offline_inventory(self):
        brokers = consumer_brokers()
        maps = {"redis-consumer-run": self.settings, "offline-01-run": self.settings.copy(),
                "airflow-training": {"REPLAY_RUN_ID": "offline-01"},
                "pipeline-config": {"KAFKA_BOOTSTRAP_SERVERS": ",".join(reversed(brokers.split(",")))}}
        import subprocess
        rendered = subprocess.check_output(["kubectl", "kustomize", str(APPS / "redis-consumer")])
        consumer, = [d for d in yaml.safe_load_all(rendered) if d["kind"] == "Deployment"
                     and d["metadata"]["name"] == "redis-consumer"]
        self.assertEqual(refs.consumer_brokers(consumer, maps), brokers)
        with patch("verify.consumer_brokers", return_value=brokers):
            check_replay_inputs(maps, "offline-01")
            for bad in ("wrong.invalid:9092", "host:0", "host:65536", "host:", "host:9092,"):
                with patch.dict(maps["pipeline-config"], KAFKA_BOOTSTRAP_SERVERS=bad), self.assertRaises(ValueError):
                    check_replay_inputs(maps, "offline-01")
            with patch.dict(maps["airflow-training"], REPLAY_RUN_ID="other"), self.assertRaises(ValueError):
                check_replay_inputs(maps, "offline-01")

    def test_run_ids_and_duplicate_inputs(self):
        for value in ("current", "base", "ends-", "-start", "a"*64, "a/b", ""):
            run = dict(self.settings, RUN_ID=value)
            maps = {"redis-consumer-run": run, "offline-01-run": run.copy(),
                    "airflow-training": {"REPLAY_RUN_ID": value},
                    "pipeline-config": {"KAFKA_BOOTSTRAP_SERVERS": "offline.invalid:9092"}}
            with self.subTest(run=value), self.assertRaises(ValueError):
                check_replay_inputs(maps, value)
        with self.assertRaises(ValueError):
            inventory("airflow-training:\n  REPLAY_RUN_ID: a\n  REPLAY_RUN_ID: b")
        self.assertEqual(inventory('{"a": ["b"]}'), {"a": ["b"]})

    def test_job_binding_guards_match_jenkins(self):
        for role, data in self.current.items():
            refs.job_template(role, data)
            job = yaml.safe_load(data["job.yaml"])
            template = job["spec"]["template"]
            container, = template["spec"]["containers"]
            if role == "replay":
                container["env"][0]["valueFrom"]["configMapKeyRef"]["optional"] = True
            else:
                container.pop("envFrom")
            with self.assertRaises(ValueError):
                check_bindings(role, template)
            with self.assertRaises(ValueError):
                refs.job_template(role, dict(data, **{"job.yaml": yaml.safe_dump(job)}))

    def test_batch_rejects_stale_run_even_on_one_stage(self):
        data = self.current["day-close"]
        for key in ("initContainers", "containers"):
            job = yaml.safe_load(data["job.yaml"])
            template = job["spec"]["template"]
            env = template["spec"][key][0]["env"]
            index, = [i for i, value in enumerate(env) if value["name"] == "RUN_ID"]
            env[index] = dict(name="RUN_ID", value="fixed")
            with self.assertRaises(ValueError):
                check_bindings("day-close", template)

    def test_replay(self):
        with self.assertRaises(ValueError):
            replay.prepare(self.current["replay"], self.settings, "wrong-id")
        job = replay.prepare(self.current["replay"], self.settings, "offline-01")
        self.assertEqual(job["metadata"]["annotations"]["team5.io/run-id"], "offline-01")
        mount = job["spec"]["template"]["spec"]["containers"][0]["volumeMounts"][0]
        self.assertEqual(mount["subPathExpr"], "releases/$(RUN_ID)/workload.parquet")

    def test_rotate_and_restore(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name, data in self.current.items():
                dest = Path(tmp) / "apps" / name
                shutil.copytree(APPS / name, dest)
                k = dest / "kustomization.yaml"
                before = k.read_bytes()
                tag = "data06" if name == "replay" else "daily-batch"
                image = "seonghyeonjo2/final-project:" + tag + "-sha-abcdef0@sha256:" + "f"*64
                candidate = {name: {"images": {name: image}}}
                self.assertEqual(writer.update(Path(tmp), candidate), [f"apps/{name}/kustomization.yaml"])
                self.assertEqual(k.read_bytes(), before.replace(data["image"].encode(), image.encode()))
                new = release(name, dest.parent)
                with patch.object(rollout, "get", return_value={"data": new}) as read:
                    state = rollout.inspect_app(name, candidate[name]["images"])
                    read.assert_called_once_with("configmap", name + "-template")
                    self.assertEqual(state["template"], image)
                    with self.assertRaises(RuntimeError):
                        rollout.inspect_app(name, {name: data["image"]})
                self.assertEqual(new["image"], image)
                self.assertEqual(yaml.safe_load(new["job.yaml"]),
                                 yaml.safe_load(data["job.yaml"].replace(data["image"], image)))
                if name == "replay":
                    replay.prepare(new, self.settings, "offline-01")
                else:
                    job = self.check_batch(new)
                    spec = job["spec"]["template"]["spec"]
                    self.assertNotIn("batch-code", {v["name"] for v in spec["volumes"]})
                    self.assertIn("sha256sum -c", spec["initContainers"][0]["args"][2])
                    for c in spec["initContainers"] + spec["containers"]:
                        self.assertFalse(any(m["mountPath"].startswith("/opt/") for m in c["volumeMounts"]))
                writer.update(Path(tmp), {name: {"images": {name: data["image"]}}})
                self.assertEqual(k.read_bytes(), before)
                self.assertEqual(release(name, dest.parent), data)

    def test_input_boundaries(self):
        for speed in ("0", "-1", "nan", "inf", "1", "17.99", "18", "40"):
            run = dict(self.settings, DATA06_REPLAY_SPEED=speed)
            maps = {"redis-consumer-run": run, "offline-01-run": run.copy(),
                    "airflow-training": {"REPLAY_RUN_ID": run["RUN_ID"]},
                    "pipeline-config": {"KAFKA_BOOTSTRAP_SERVERS": "offline.invalid:9092"}}
            try:
                speeds.validate_replay_speed(float(speed), speeds.DEFAULT_RETENTION_SECONDS)
            except ValueError:
                with self.assertRaises(ValueError):
                    check_replay_inputs(maps, run["RUN_ID"])
            else:
                check_replay_inputs(maps, run["RUN_ID"])
        for value in (" ", "fake-in", "not a topic"):
            for key in ("redis-consumer-run", "offline-01-run"):
                maps[key].update(DATA06_REPLAY_SPEED="1", REFINED_TOPIC=value)
            with self.assertRaises(ValueError):
                check_replay_inputs(maps, run["RUN_ID"])

    def test_ssh_plan_only(self):
        # plan_for only reads the two local fixtures. Never call reconcile or execute the returned command.
        run = self.settings["RUN_ID"]
        request = dict(replay_run_id=run, behavior_topic="fake-in", behavior_end_offsets={"0": 5},
                       boundary_id="a"*64)
        flags = ["runner", "--automatic", "--online", "--submit", "--run-id", run,
                 "--action-topic", "fake-in", "--silver-root", "s3a://fixture", "--watch"]
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder/"start-offsets.json").write_text(json.dumps(dict(run_id=run, behavior={"0": 1})))
            for enabled, pinned in (("false", False), ("true", False), ("true", True)):
                command = flags + (["--release-template"] if pinned else [])
                (folder/"launch-plan.json").write_text(json.dumps(dict(run_id=run, command_without_start_offsets=command)))
                with patch.object(os, "environ", {"DAY_CLOSE_RELEASE_TEMPLATE": enabled}):
                    args, *_, offsets = ssh.plan_for(folder, request, "2026-01-01")
                self.assertEqual(args.count("--release-template"), int(enabled == "true"))
                self.assertNotIn("--watch", args)
                self.assertEqual(offsets, {"0": [1, 5]})

    def consumer_fixture(self):
        import subprocess
        rendered = subprocess.check_output(["kubectl", "kustomize", str(APPS / "redis-consumer")])
        consumer, = [doc for doc in yaml.safe_load_all(rendered) if doc["kind"] == "Deployment"
                     and doc["metadata"]["name"] == "redis-consumer"]
        container, = [item for item in consumer["spec"]["template"]["spec"]["containers"]
                      if item["name"] == "redis-consumer"]
        entry, = [item for item in container["env"] if item["name"] == "KAFKA_BOOTSTRAP_SERVERS"]
        entry.clear()
        entry.update(name="KAFKA_BOOTSTRAP_SERVERS", value="offline.invalid:9092")
        # The offline job and simulated rollout must use the same synthetic run.
        annotations = consumer["spec"]["template"]["metadata"].setdefault("annotations", {})
        annotations["team5.io/replay-run"] = self.settings["RUN_ID"]
        return consumer

    def test_stale_consumer_rollout_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "stale consumer rollout"):
            refs.linked_consumer(self.consumer_fixture(), "different-run")

    def test_effective_dependencies(self):
        run = self.settings["RUN_ID"]
        old = self.current["day-close"]
        image = "seonghyeonjo2/final-project:daily-batch-sha-abcdef0@sha256:" + "f"*64
        new = {"image": image, "job.yaml": old["job.yaml"].replace(old["image"], image)}
        for data, spark in ((old, True), (old, False), (new, True), (new, False)):
            job = self.check_batch(data, online=True,
                                   online_redis_secret="fixture-redis", interest_definition_version="1",
                                   spark_publisher=spark)
            evidence = dict(replay_run_id=run, release_template=True, delta_state_phase="Bound",
                            workload_path=f"releases/{run}/workload.parquet",
                            online_redis_secret="fixture-redis", configmaps={}, secret_keys={})
            # GitOps and the runner have separate contracts. The latter injects the silver path.
            for manifest in (job, yaml.safe_load(self.current["replay"]["job.yaml"]),
                             yaml.safe_load(self.current["day-close"]["job.yaml"])):
                pod, = refs.pods(manifest)
                self.assertEqual([v["persistentVolumeClaim"]["claimName"] for v in pod["volumes"]
                                  if "persistentVolumeClaim" in v], ["delta-state"])
                for kind, name, keys, optional in refs.references(pod):
                    self.assertFalse(optional)
                    if kind == "secret" and not keys:
                        keys = secrets[name]
                    group = evidence["secret_keys" if kind == "secret" else "configmaps"]
                    group.setdefault(name, []).extend(keys)
                if manifest is job:
                    self.assertEqual("fallback-publisher" in evidence["secret_keys"], not spark)
                    self.assertNotIn("DATA06_SILVER_DELTA_URI", evidence["configmaps"]["delta-storage"])
                    self.assertIn("fixture-redis", evidence["secret_keys"])
            self.assertIn("fallback-publisher", evidence["secret_keys"])
            evidence["spark_publisher"] = spark
            if spark:
                evidence["secret_keys"].pop("fallback-publisher")
            for invalid in (1, "true", None):
                with self.assertRaises(ValueError):
                    check_dependencies(dict(evidence, spark_publisher=invalid), run, data["image"])
            self.assertEqual("day-batch-redis-14e677942425" in evidence["configmaps"],
                             ":daily-batch-sha-" not in data["image"])
            check_dependencies(evidence, run, data["image"])
            maps = {"redis-consumer-run": self.settings, "nov-full-20261212-run": self.settings.copy(),
                    "airflow-training": {"REPLAY_RUN_ID": run,
                                         "REPLAY_FIRST_CUTOFF_UTC": "2019-11-27T00:00:00Z",
                                         "REPLAY_INTERVAL_HOURS": "6"},
                    "pipeline-config": {"KAFKA_BOOTSTRAP_SERVERS": "offline.invalid:9092"}}
            targets = {"replay": [{"data": self.current["replay"]}], "day-close": [{"data": data}]}
            refs.job_snapshot(targets, maps, evidence, run, self.consumer_fixture())
            with self.assertRaises(ValueError):
                check_dependencies(dict(evidence, kind="Secret"), run, data["image"])
            for field, value in (("release_template", False), ("delta_state_phase", "Pending"),
                                 ("workload_path", "old"), ("replay_run_id", "old")):
                with self.assertRaises(ValueError):
                    check_dependencies({**evidence, field: value}, run, data["image"])
            for group in ("configmaps", "secret_keys"):
                for name, keys in evidence[group].items():
                    if name in ("redis-consumer-run", "pipeline-config"):
                        continue  # Verified separately by check_replay_inputs.
                    for key in set(keys):
                        partial = {**evidence[group], name: [k for k in keys if k != key]}
                        with self.subTest(name=name, key=key), self.assertRaises(ValueError):
                            check_dependencies({**evidence, group: partial}, run, data["image"])

    def check_batch(self, data, **options):
        args = SimpleNamespace(template=BATCH, automatic=True, release_template=True,
            namespace="default", run_id="offline-01", retry_day=None, october_parquet="/fake",
            kafka="offline.invalid", refined_topic="fake", redis_group="fake", bronze_root="/fake",
            silver_root="/fake", start_offsets={"0": 1}, wait_seconds=1, **options)
        with patch.object(runner, "kube", side_effect=["", json.dumps({"data": data})]):
            job = runner.day_job(args, datetime(2026, 1, 2, tzinfo=timezone.utc),
                                 {"boundary_id": "offline"}, {}, {}, "/fake/completion")
        spec = job["spec"]["template"]["spec"]
        stages = spec["initContainers"] + spec["containers"]
        self.assertEqual([c["name"] for c in stages],
                         ["wait-for-processing", "quality", "rank", "interest", "publish"])
        self.assertEqual({c["image"] for c in stages}, {data["image"]})
        return job

    def test_retry_preserves_code_source(self):
        args = SimpleNamespace(namespace="default", template=BATCH)
        old = json.loads(BATCH.read_bytes())
        pod = old["spec"]["template"]["spec"]
        for c in pod["initContainers"] + pod["containers"]:
            c["image"] = "seonghyeonjo2/final-project:daily-batch-sha-123abcd@sha256:" + "a"*64
        for legacy in (True, False):
            if not legacy:
                pod["volumes"] = [v for v in pod["volumes"] if v["name"] != "batch-code"]
                for c in pod["initContainers"] + pod["containers"]:
                    c["volumeMounts"] = [m for m in c["volumeMounts"] if m["name"] != "batch-code"]
            with patch.object(runner, "kube", return_value=json.dumps(old)) as read:
                manifest, image = runner.release_input(args, "day-close-a2-auto", 2)
                self.assertEqual(read.call_count, 1)
                result = manifest["spec"]["template"]["spec"]
                self.assertEqual(result["volumes"], pod["volumes"])
                for c, prev in zip(result["initContainers"] + result["containers"],
                                   pod["initContainers"] + pod["containers"], strict=True):
                    self.assertEqual(image, prev["image"])
                    self.assertEqual(c["volumeMounts"], prev["volumeMounts"])

    def test_existing_day_keeps_original_image(self):
        args = SimpleNamespace(namespace="default", template=BATCH)
        old = self.current["day-close"]
        with patch.object(runner, "kube", return_value=json.dumps(yaml.safe_load(old["job.yaml"]))) as read:
            self.assertEqual(runner.release_input(args, "day-close-a1-auto", 1)[1], old["image"])
            read.assert_called_once_with("default", "get", "job", "day-close-a1-auto",
                                         "--ignore-not-found", "-o", "json")

    def test_reject_unpinned_and_wrong_role(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name, data in self.current.items():
                dest = Path(tmp) / name
                shutil.copytree(APPS / name, dest)
                k = dest / "kustomization.yaml"
                before = k.read_bytes()
                other = "day-close" if name == "replay" else "replay"
                for image in (data["image"].split("@")[0], self.current[other]["image"]):
                    k.write_bytes(before.replace(data["image"].encode(), image.encode()))
                    with self.assertRaisesRegex(ValueError, "Invalid image"):
                        release(name, Path(tmp))

    def test_unsafe_job_overrides(self):
        for name, data in self.current.items():
            for change in ("parallelism", "completions", "token", "command", "mount"):
                with self.subTest(name=name, change=change):
                    job = yaml.safe_load(data["job.yaml"])
                    spec = job["spec"]
                    pod = spec["template"]["spec"]
                    stage = (pod.get("initContainers") or pod["containers"])[0]
                    if change == "token":
                        pod["automountServiceAccountToken"] = True
                    elif change == "command":
                        stage["args"][-1] = "publish"
                    elif change == "mount":
                        stage["volumeMounts"][0]["mountPath"] = "/other"
                    else:
                        spec[change] = 2
                    cm = dict(apiVersion="v1", kind="ConfigMap", metadata={"name": name + "-template"},
                              data={"image": data["image"], "job.yaml": yaml.safe_dump(job)})
                    with patch("verify.subprocess.check_output", return_value=yaml.safe_dump(cm)):
                        with self.assertRaises(ValueError):
                            release(name)

    def test_misplaced_init_stage(self):
        data = self.current["day-close"]
        job = yaml.safe_load(data["job.yaml"])
        pod = job["spec"]["template"]["spec"]
        pod["containers"].insert(0, pod["initContainers"].pop())
        cm = dict(apiVersion="v1", kind="ConfigMap", metadata={"name": "day-close-template"},
                  data={"image": data["image"], "job.yaml": yaml.safe_dump(job)})
        with patch("verify.subprocess.check_output", return_value=yaml.safe_dump(cm)):
            with self.assertRaisesRegex(ValueError, "Unexpected Job template"):
                release("day-close")

    def test_past_digest_only_retry_is_blocked(self):
        args = SimpleNamespace(namespace="default", template=BATCH)
        data = self.current["day-close"]
        previous = data["job.yaml"].replace(data["image"], "docker.io/seonghyeonjo2/final-project@" +
                                            data["image"].split("@")[1])
        with patch.object(runner, "kube", return_value=json.dumps(yaml.safe_load(previous))):
            with self.assertRaises(ValueError):
                runner.release_input(args, "day-close-a2-auto", 2)

    def test_no_extra_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "replay"
            shutil.copytree(APPS / "replay", dest)
            with (dest / "kustomization.yaml").open("ab") as fp:
                fp.write(b"\nresources: [job.yaml.txt]\n")
            with self.assertRaises(ValueError):
                release("replay", Path(tmp))

    def test_retry(self):
        args = SimpleNamespace(namespace="default", template=BATCH)
        old = self.current["day-close"]
        with patch.object(runner, "kube", return_value=json.dumps(yaml.safe_load(old["job.yaml"]))) as mock:
            self.assertEqual(runner.release_input(args, "day-close-a2-auto", 2)[1], old["image"])
            self.assertEqual(mock.call_count, 1)
        with patch.object(runner, "kube", return_value=""):
            with self.assertRaises(ValueError):
                runner.release_input(args, "day-close-a2-auto", 2)


if __name__ == "__main__":
    root = Path(sys.argv.pop(1)).resolve()
    K8S = root / "infra/srcs/kubernetes"
    BATCH = root / "mlops/deploy/day-close-286/batch-template.json"
    sys.path.insert(0, str(K8S / "day-close"))
    replay = load(K8S / "replay/start.py")
    runner = load(BATCH.with_name("boundary_runner.py"))
    sys.path[:0] = [str(K8S / "ci-cd" / sub) for sub in ("argocd", "dispatcher")]
    import gitops_main as writer
    import external_refs as refs
    secrets = yaml.safe_load((K8S/"ci-cd/config/contracts.yaml").read_bytes())["secrets"]
    ssh = load(root/"mlops/deploy/airflow/day_close_ssh.py")
    speeds = load(root/"data-pipeline/data06/replay_policy.py")
    import rollout
    unittest.main()
