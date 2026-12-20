from pathlib import Path
import unittest
import tempfile
import shutil
import subprocess

import yaml

from verify import (APP, HERE, COMMIT, CONFIG, EXECUTOR, TEMPLATE, RELEASE,
                    check_snapshot, verify)


def render(app):
    docs = yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(app)]))
    return {(d["kind"], d["metadata"]["name"]): d for d in docs}


class ReleaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.original = render(APP)
        cls.inputs = {n: cls.original["ConfigMap", n]["data"] for n in (CONFIG, EXECUTOR)}

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.app = root / "apps/airflow"
        shutil.copytree(APP, self.app)
        component = root / "migration/airflow-ml"
        component.mkdir(parents=True)
        shutil.copyfile(HERE / "kustomization.yaml", component / "kustomization.yaml")
        self.path = self.app / "worker-release.yaml"

    def release(self, commit, image_commit, digest):
        doc = yaml.safe_load(self.path.read_bytes())
        doc["data"] = {"gitCommit": commit, "image":
                       "seonghyeonjo2/final-project:ml-train-sha-" + image_commit + digest}
        self.path.write_bytes(yaml.safe_dump(doc).encode())

    def test_current(self):
        verify(self.inputs, self.app)
        self.assertNotIn(("ConfigMap", "airflow-training"), self.original)
        self.assertNotIn(("ConfigMap", "airflow-dag"), self.original)

    def test_next_and_restore(self):
        before = self.path.read_bytes()
        commit = "a"*40 if self.inputs[CONFIG][COMMIT] != "a"*40 else "b"*40
        self.release(commit, commit, "@sha256:" + "c"*64)
        result = verify(self.inputs, self.app)
        self.assertEqual(result[CONFIG][COMMIT], commit)
        after = render(self.app)
        self.assertEqual(after.keys(), self.original.keys())
        self.assertEqual({k for k in after if self.original[k] != after[k]},
                         {("ConfigMap", n) for n in (CONFIG, EXECUTOR, RELEASE)})
        self.path.write_bytes(before)
        self.assertEqual(render(self.app), self.original)

    def test_mismatched_commit(self):
        self.release("a"*40, "b"*40, "@sha256:"+"c"*64)
        with self.assertRaises(ValueError):
            verify(self.inputs, self.app)

    def test_no_digest(self):
        self.release("a"*40, "a"*40, "")
        with self.assertRaises(ValueError):
            verify(self.inputs, self.app)

    def test_drift(self):
        with self.assertRaises(ValueError):
            check_snapshot({CONFIG: {COMMIT: "incorrect"}})

    def test_memory_change(self):
        path = self.app / "worker-config.yaml"
        path.write_bytes(path.read_bytes().replace(b"10Gi", b"11Gi"))
        with self.assertRaises(ValueError):
            verify(self.inputs, self.app)

    def test_root_cutover_is_explicit(self):
        from verify import ROOT_DIR, LEGACY, OUTPUT
        old = {**self.inputs, CONFIG: {**self.inputs[CONFIG], OUTPUT: LEGACY}}
        with self.assertRaises(ValueError):
            verify(old, self.app)
        self.assertEqual(verify(old, self.app, migrate_root=True)[CONFIG][OUTPUT], ROOT_DIR)
        self.assertEqual(old[CONFIG][OUTPUT], LEGACY)
        for path in (ROOT_DIR + "/other", "/", ROOT_DIR + "/../logs"):
            with self.assertRaises(ValueError):
                verify({**old, CONFIG: {**old[CONFIG], OUTPUT: path}}, self.app, migrate_root=True)

    def test_missing_output(self):
        with self.assertRaises(ValueError):
            verify({**self.inputs, CONFIG: {COMMIT: "old"}}, self.app)

    def test_duplicate_commit(self):
        pod = yaml.safe_load(self.inputs[EXECUTOR][TEMPLATE])
        pod["spec"]["containers"][0]["env"].append({"name": COMMIT, "value": "old"})
        with self.assertRaises(ValueError):
            verify({**self.inputs, EXECUTOR: {TEMPLATE: yaml.safe_dump(pod)}}, self.app)

    def test_no_training_overwrite(self):
        with self.assertRaises(ValueError):
            verify({**self.inputs, "airflow-training": {}}, self.app)


if __name__ == "__main__":
    unittest.main()
