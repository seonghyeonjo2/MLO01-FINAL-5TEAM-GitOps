"""Only fixture receipts, local Kustomize, temporary files and mock cluster reads."""
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import yaml
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/airflow-task"))
from seed import APP, POD, seed

NAME = "airflow-task-release"


def render(app):
    return list(yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(app)])))


class TaskRelease(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.app = self.root / "apps" / NAME
        self.app.mkdir(parents=True)
        shutil.copyfile(APP / POD, self.app / POD)
        self.old = receipt("airflow-task", sha="a"*40)
        self.new = receipt("airflow-task", sha="b"*40)

    def test_registered_task(self):
        cm, = render(APP)
        self.assertEqual((cm["kind"], cm["metadata"]["name"]), ("ConfigMap", NAME))
        data = cm["data"]
        image = data["image"]
        self.assertRegex(image, r"^seonghyeonjo2/final-project:airflow-task-sha-[0-9a-f]{7}@sha256:[0-9a-f]{64}$")
        pod = yaml.safe_load(data["daily-task.yaml"])
        original = (APP / POD).read_text(encoding="utf8")
        self.assertEqual(pod, yaml.safe_load(writer.pinned_inputs.daily(original).replace("__TASK_IMAGE__", image)))
        base, = [c for c in pod["spec"]["containers"] if c["name"] == "base"]
        self.assertEqual(base["image"], image)

    def test_seed_guards(self):
        with self.assertRaises(ValueError):
            seed(self.old, self.new["commit"], self.app)
        for key, value in (("targets", ["airflow"]), ("image", "airflow-task:latest")):
            with patch.dict(self.old["images"]["airflow-task"], {key: value}), self.assertRaises(ValueError):
                seed(self.old, self.old["commit"], self.app)
        self.assertFalse((self.app / "kustomization.yaml").exists())
        seed(self.old, self.old["commit"], self.app)
        with self.assertRaises(FileExistsError):
            seed(self.new, self.new["commit"], self.app)

    def test_update_and_restore(self):
        seed(self.old, self.old["commit"], self.app)
        initial = render(self.app)
        for candidate in (self.new, self.old):
            apps = release.build_plan(candidate, feedback=False)["applications"]
            self.assertEqual(set(apps), {NAME})
            self.assertEqual(writer.update(self.root, apps), [f"apps/{NAME}/kustomization.yaml"])
            cm, = render(self.app)
            self.assertEqual((cm["kind"], cm["metadata"]["name"]), ("ConfigMap", NAME))
            data = cm["data"]
            task = data["daily-task.yaml"]
            inputs = writer.pinned_inputs
            with tempfile.TemporaryDirectory() as folder, patch.object(ci, "OUT", Path(folder)):
                frozen = inputs.freeze(ci.OUT / "inputs", {inputs.DAILY: (self.app / POD).read_bytes()}, "a"*40)
                artifact = ci.task_release(dict(candidate, gitops_revision="a"*40), frozen)
                self.assertEqual(yaml.safe_load(task), yaml.safe_load(artifact["data"]["daily-task.yaml"]))
            with patch.object(rollout, "get", return_value=cm):
                state = rollout.inspect_app(NAME, apps[NAME]["images"])
            fake = Mock()
            fake.kube.side_effect = [initial[0]["data"]["daily-task.yaml"], task]
            with patch.object(writer.time, "sleep"):
                writer.check_projection(fake, NAME, state, self.root)
            self.assertEqual(fake.kube.call_count, 2 if candidate == self.new else 1)
        self.assertEqual(render(self.app), initial)

    def test_reject_changed_task_spec(self):
        seed(self.old, self.old["commit"], self.app)
        path = self.app / POD
        path.write_bytes(path.read_bytes().replace(b"automountServiceAccountToken: false",
                                                  b"automountServiceAccountToken: true"))
        with self.assertRaisesRegex(RuntimeError, "daily task template changed"):
            writer.update(self.root, release.build_plan(self.new, feedback=False)["applications"])

    def test_scheduler_projection(self):
        docs = render(APP.parent / "airflow")
        deploy, = [doc for doc in docs if doc["kind"] == "Deployment"]
        spec = deploy["spec"]["template"]["spec"]
        scheduler, = [c for c in spec["containers"] if c["name"] == "scheduler"]
        mount, = [m for m in scheduler["volumeMounts"] if m["name"] == "executor"]
        self.assertEqual(mount, dict(name="executor", mountPath="/opt/airflow/executor", readOnly=True))
        volume, = [v for v in spec["volumes"] if v["name"] == "executor"]
        ml, daily = [v["configMap"] for v in volume["projected"]["sources"]]
        self.assertEqual(ml["name"], "airflow-executor")
        self.assertEqual(ml["items"][0]["path"], "pod_template_file.yaml")
        self.assertEqual(daily, dict(name=NAME, optional=True, items=[dict(key="daily-task.yaml", path="daily-task.yaml")]))
        self.assertFalse(any(doc["metadata"]["name"] == NAME for doc in docs))
        fake = Mock()
        fake.kube.return_value = "kind: Pod"
        with patch.object(writer.time, "sleep"), self.assertRaisesRegex(RuntimeError, "not projected"):
            writer.check_projection(fake, NAME, dict(template=self.old["images"]["airflow-task"]["image"]), APP.parents[1])

    def test_app_source(self):
        apps = list(yaml.safe_load_all((ARGO / "gitops-main.yaml").read_bytes()))
        app, = [a for a in apps if a["metadata"]["name"] == NAME]
        self.assertEqual(app["spec"]["source"]["path"], "apps/" + NAME)
        self.assertEqual(app["spec"]["source"]["targetRevision"], "main")
        self.assertEqual(app["spec"]["source"]["repoURL"], writer.URL)
        self.assertIn("automated", app["spec"]["syncPolicy"])


if __name__ == "__main__":
    CI = Path(sys.argv.pop(1)).resolve() / "infra/srcs/kubernetes/ci-cd"
    ARGO = CI / "argocd"
    sys.path.insert(0, str(CI / "dispatcher/tests"))
    from test_release import ci, receipt, release
    import gitops_main as writer
    import rollout
    unittest.main()
