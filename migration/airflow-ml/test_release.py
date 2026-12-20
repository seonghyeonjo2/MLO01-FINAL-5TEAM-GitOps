from pathlib import Path
import unittest
import tempfile
import shutil

import yaml

from verify import APP, COMMIT, CONFIG, EXECUTOR, TEMPLATE, check_snapshot, verify


def fixture():
    pod = {"apiVersion": "v1", "kind": "Pod", "spec": {
        "containers": [{"name": "base", "image": "old",
                        "env": [{"name": COMMIT, "value": "old"}],
                        "envFrom": [{"configMapRef": {"name": "airflow-training"}}]}],
        "volumes": [{"name": "shared", "persistentVolumeClaim": {"claimName": "airflow-shared"}}]}}
    return {CONFIG: {COMMIT: "old", "ML_RETRAINING_OUTPUT_ROOT": "/offline/keep"},
            EXECUTOR: {TEMPLATE: yaml.safe_dump(pod)}}


class ReleaseTest(unittest.TestCase):
    def test_current(self):
        verify(fixture())

    def test_next(self):
        with tempfile.TemporaryDirectory() as tmp:
            app = Path(tmp) / "app"
            shutil.copytree(APP, app)
            path = app / "worker-release.yaml"
            doc = yaml.safe_load(path.read_bytes())
            release = doc["data"]
            release["image"] = release["image"].split("ml-train-sha-")[0] + "ml-train-sha-" + "a"*40 + "@sha256:" + "b"*64
            path.write_bytes(yaml.safe_dump(doc).encode())
            with self.assertRaises(ValueError):
                verify(fixture(), app)
            release["gitCommit"] = "a"*40
            path.write_bytes(yaml.safe_dump(doc).encode())
            verify(fixture(), app)
            release["image"] = release["image"].split("@")[0]
            path.write_bytes(yaml.safe_dump(doc).encode())
            with self.assertRaises(ValueError):
                verify(fixture(), app)

    def test_snapshot_drift(self):
        with self.assertRaises(ValueError):
            check_snapshot(fixture())

    def test_missing_output(self):
        inputs = fixture()
        del inputs[CONFIG]["ML_RETRAINING_OUTPUT_ROOT"]
        with self.assertRaises(ValueError):
            verify(inputs)

    def test_duplicate_commit(self):
        inputs = fixture()
        pod = yaml.safe_load(inputs[EXECUTOR][TEMPLATE])
        env = pod["spec"]["containers"][0]["env"]
        env.append(dict(env[0]))
        inputs[EXECUTOR][TEMPLATE] = yaml.safe_dump(pod)
        with self.assertRaises(ValueError):
            verify(inputs)

    def test_no_training_overwrite(self):
        inputs = fixture()
        inputs["airflow-training"] = {}
        with self.assertRaises(ValueError):
            verify(inputs)


if __name__ == "__main__":
    unittest.main()
