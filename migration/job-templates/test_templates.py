"""Run with the trusted, local Encore source checkout as the sole argument."""
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import shutil
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import yaml

from verify import APPS, check_replay_inputs, release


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

    def test_source_contract(self):
        for name, data in self.current.items():
            original = yaml.safe_load((K8S / name / "job.yaml").read_bytes())
            spec = original["spec"]["template"]["spec"]
            for c in spec.get("initContainers", []) + spec["containers"]:
                c["image"] = data["image"]
            self.assertEqual(yaml.safe_load(data["job.yaml"]), original)

    def test_preflight(self):
        maps = {"redis-consumer-run": self.settings, "nov-full-20261212-run": self.settings.copy()}
        with self.assertRaises(ValueError):
            check_replay_inputs(maps, "offline-01")
        maps["pipeline-config"] = {"KAFKA_BOOTSTRAP_SERVERS": "offline.invalid:9092"}
        check_replay_inputs(maps, "offline-01")
        for key in self.settings:
            maps["nov-full-20261212-run"] = {**self.settings, key: "different"}
            with self.assertRaises(ValueError):
                check_replay_inputs(maps, "offline-01")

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
                    self.check_batch(new)
                writer.update(Path(tmp), {name: {"images": {name: data["image"]}}})
                self.assertEqual(k.read_bytes(), before)
                self.assertEqual(release(name, dest.parent), data)

    def check_batch(self, data):
        args = SimpleNamespace(template=BATCH, automatic=True, release_template=True,
            namespace="default", run_id="offline-01", retry_day=None, october_parquet="/fake",
            kafka="offline.invalid", refined_topic="fake", redis_group="fake", bronze_root="/fake",
            silver_root="/fake", start_offsets={}, wait_seconds=1)
        with patch.object(runner, "kube", side_effect=["", json.dumps({"data": data})]):
            job = runner.day_job(args, datetime(2026, 1, 2, tzinfo=timezone.utc),
                                 {"boundary_id": "offline"}, {}, {}, "/fake/completion")
        spec = job["spec"]["template"]["spec"]
        stages = spec["initContainers"] + spec["containers"]
        self.assertEqual([c["name"] for c in stages],
                         ["wait-for-processing", "quality", "rank", "interest", "publish"])
        self.assertEqual({c["image"] for c in stages}, {data["image"]})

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
    import rollout
    unittest.main()
