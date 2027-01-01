"""Offline only. Pass the Encore checkout as the first argument."""
from copy import deepcopy
import runpy
import subprocess
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

from verify import ROOT, TASK, audit, check

ENCORE = Path(sys.argv.pop(1)).resolve()


class Sources(unittest.TestCase):
    def test_inventory(self):
        counts, pending = check(ROOT, ENCORE, True)
        self.assertEqual(pending, not (ROOT / "apps" / TASK / "kustomization.yaml").exists())
        self.assertGreater(counts[0], 0)

    def test_runtime_mapping(self):
        script = ENCORE / "infra/srcs/kubernetes/ci-cd/argocd/runtime_code.py"
        runtime = runpy.run_path(str(script))
        rules = yaml.safe_load((ROOT / "migration/ownership/sources.yaml").read_bytes())
        rendered = {}
        apps = ["frontend", "redis-consumer", "delta"]
        if "live-redis-consumer" in rules["applications"]:
            apps.append("live-redis-consumer")
        for app in apps:
            raw = subprocess.check_output(["kubectl", "kustomize", str(ROOT / rules["applications"][app])])
            rendered[app] = list(yaml.safe_load_all(raw))
        required = runtime["bindings"](rendered, rules)
        expected = set(rules["externalConfigMaps"]["runtimeMounts"])
        consumer, = [d for d in rendered["redis-consumer"] if d["metadata"]["name"] == "redis-consumer"]
        native = runtime["redis_mode"](consumer["spec"]["template"]["spec"]) == "image"
        if native:
            expected.remove(runtime["MOUNTS"]["redis-consumer"].config)
        self.assertEqual({name for _, name, _ in required}, expected)
        count = 6 if native else 7
        if "live-redis-consumer" in rendered:
            self.assertEqual(required["configmap", "live-history-append-cde0bc478547", False], {"refined.py"})
            count += 1
        self.assertEqual(sum(map(len, required.values())), count)
        self.assertIn({"verify-saved-restart.py", "partitioned_restart.py"}, required.values())
        bad = deepcopy(rules)
        bad["externalConfigMaps"]["runtimeMounts"].pop()
        with self.assertRaises(ValueError):
            runtime["bindings"](rendered, bad)
        for app, docs in rendered.items():
            for doc in docs:
                if doc["kind"] != "Deployment":
                    continue
                copy = deepcopy(doc)
                pod = copy["spec"]["template"]["spec"]
                if native and doc is consumer:
                    pod["containers"][0]["volumeMounts"].append(dict(name="bad", mountPath="/opt/data06"))
                for volume in pod["volumes"]:
                    if volume.get("configMap", {}).get("name") in rules["externalConfigMaps"]["runtimeMounts"]:
                        volume["configMap"]["optional"] = True
                altered = {app: [copy if d is doc else d for d in docs]}
                with self.subTest(app=app, dep=doc["metadata"]["name"]), self.assertRaises(ValueError):
                    runtime["bindings"](altered, rules)

    def test_initial_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            for folder in ("apps", "migration"):
                shutil.copytree(ROOT / folder, root / folder)
            target = root / "apps" / TASK
            if not (target / "kustomization.yaml").exists():
                with self.assertRaisesRegex(ValueError, "Seed"):
                    check(root, ENCORE)
                seed = runpy.run_path(str(ROOT / "scripts/airflow-task/seed.py"))["seed"]
                image = "seonghyeonjo2/final-project:airflow-task-sha-aaaaaaa@sha256:" + "b"*64
                seed({"schema": 1, "commit": "a"*40, "images": {"airflow-task": {
                    "image": image, "targets": [TASK]}}}, "a"*40, target)
            counts, pending = check(root, ENCORE)
            self.assertFalse(pending)
            print("Complete fixture:", counts)

    def test_deployment_inputs_only(self):
        # Jenkins snapshots only apps and the ownership map. No tools are needed.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            shutil.copytree(ROOT / "apps", root / "apps")
            rules = Path("migration/ownership/sources.yaml")
            (root / rules).parent.mkdir(parents=True)
            shutil.copyfile(ROOT / rules, root / rules)
            self.assertEqual(check(root, ENCORE, True), check(ROOT, ENCORE, True))

    def test_invalid(self):
        rules = dict(applications={"a": "apps/a"}, configMaps={}, externalConfigMaps={})
        for kind in ("Secret", "ConfigMap", "Job"):
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                audit(rules, {"a": [dict(kind=kind, metadata=dict(name="x"))]})
        doc = dict(kind="Deployment", metadata=dict(name="a"))
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            audit(rules, {"a": [doc, doc]})
        with self.assertRaisesRegex(ValueError, "Unknown ConfigMap"):
            audit(rules, {"a": [dict(doc, spec={"configMapRef": {"name": "missing"}})]})
        with self.assertRaisesRegex(ValueError, "External"):
            audit(dict(rules, configMaps={"a": ["x"]}, externalConfigMaps={"other": ["x"]}), {"a": [doc]})


if __name__ == "__main__":
    unittest.main()
