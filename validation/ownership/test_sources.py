"""Offline only. Pass the Encore checkout as the first argument."""
import runpy
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

from verify import ROOT, TASK, audit, check

ENCORE = Path(sys.argv.pop(1)).resolve()


class Sources(unittest.TestCase):
    def test_inventory(self):
        counts, pending = check(ROOT, ENCORE, True)
        self.assertEqual(pending, not (ROOT / "apps" / TASK / "kustomization.yaml").exists())
        self.assertGreater(counts[0], 0)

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
