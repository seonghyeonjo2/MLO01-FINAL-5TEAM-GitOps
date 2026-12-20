"""Offline comparison of two local Airflow trees. Does not import or run DAGs."""
import ast
from copy import deepcopy
from pathlib import Path
import subprocess
import sys
import unittest

import yaml
from verify import COMMIT, CONFIG, EXECUTOR, RELEASE, TEMPLATE, config_maps, pair, project_dags

ROOT = Path(__file__).resolve().parents[2]
CONTROL = "airflow-control-config"
TASK = "airflow-task-release"
OUTPUT = "ML_RETRAINING_OUTPUT_ROOT"


def render(path):
    return list(yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(path)])))


def deployment(docs):
    obj, = [doc for doc in docs if doc["kind"] == "Deployment" and doc["metadata"]["name"] == "airflow"]
    return obj["spec"]["template"]["spec"]


class Alignment(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = render(ROOT / "apps/airflow")
        cls.source = render(ENCORE / "infra/srcs/kubernetes/airflow")
        cls.maps = config_maps(cls.app)
        cls.dev = config_maps(cls.source)
        cls.task = config_maps(render(ROOT / "apps" / TASK))[TASK]

    def test_control(self):
        pod = deployment(self.app)
        images = {c["name"]: c["image"] for c in pod["initContainers"] + pod["containers"]}
        self.assertEqual(set(images), {"migrate", "api", "scheduler", "dag-processor"})
        self.assertEqual(len(set(images.values())), 1)
        self.assertRegex(images["api"], r"^seonghyeonjo2/final-project:airflow-control-sha-[a-f0-9]{7}@sha256:[a-f0-9]{64}$")
        other = deepcopy(deployment(self.source))
        project_dags(other)
        for c in other["containers"]:
            for env in c.get("env", []):
                if "fieldRef" in env.get("valueFrom", {}):
                    env["valueFrom"]["fieldRef"].setdefault("apiVersion", "v1")
        for volume in other["volumes"]:
            for source in volume.get("projected", {}).get("sources", []):
                for item in source.get("downwardAPI", {}).get("items", []):
                    item["fieldRef"].setdefault("apiVersion", "v1")
        self.assertTrue(pod == other, "Airflow control pod differs from Encore")
        self.assertTrue(self.maps[CONTROL] == self.dev[CONTROL])
        self.assertEqual(self.maps[CONTROL]["AIRFLOW__CORE__EXECUTOR"], "KubernetesExecutor")

    def test_training(self):
        release = self.maps[RELEASE]
        pair(release)
        self.assertEqual(release, self.dev[RELEASE])
        config = self.maps[CONFIG]
        self.assertEqual(config[OUTPUT], "/opt/airflow/shared/retraining")
        self.assertTrue(config == self.dev[CONFIG], "Unexpected Airflow runtime configuration")
        self.assertEqual(config[COMMIT], release["gitCommit"])
        worker = yaml.safe_load(self.maps[EXECUTOR][TEMPLATE])
        base = worker["spec"]["containers"][0]
        self.assertEqual((base["name"], base["image"]), ("base", release["image"]))
        self.assertEqual([e["value"] for e in base["env"] if e["name"] == COMMIT], [release["gitCommit"]])
        other = yaml.safe_load(self.dev[EXECUTOR][TEMPLATE])
        project_dags(other["spec"])
        resources = other["spec"]["containers"][0]["resources"]
        resources.setdefault("limits", {"memory": "10Gi"})
        self.assertTrue(worker == other, "Unexpected executor drift")
        self.assertEqual(base["resources"]["limits"]["memory"], "10Gi")
        self.assertEqual(base["resources"]["requests"]["memory"], "7Gi")

    def test_runtime_ownership(self):
        sys.path.insert(0, str(ENCORE / "infra/srcs/kubernetes/ci-cd/argocd"))
        from airflow_policy import RUNTIME_FIELDS
        external = RUNTIME_FIELDS["airflow-training"] | {"ML_REQUIRE_CUTOFF_MANIFESTS"}
        for name in (CONFIG, CONTROL):
            self.assertFalse(external.intersection(self.maps[name]))
        controller = deployment(self.app)
        worker = yaml.safe_load(self.maps[EXECUTOR][TEMPLATE])["spec"]
        for spec in (controller, worker):
            shared, = [v for v in spec["volumes"] if v["name"] == "shared"]
            self.assertEqual(shared["persistentVolumeClaim"]["claimName"], "airflow-shared")
            for c in spec.get("initContainers", []) + spec["containers"]:
                refs = [e["configMapRef"]["name"] for e in c["envFrom"] if "configMapRef" in e]
                self.assertEqual([r for r in refs if r in (CONFIG, "airflow-training")],
                                 [CONFIG, "airflow-training"])
                self.assertFalse((external | {OUTPUT}).intersection(e["name"] for e in c.get("env", [])))
                mount, = [v for v in c["volumeMounts"] if v["name"] == "shared"]
                self.assertEqual(mount["mountPath"], "/opt/airflow/shared")
        daily = yaml.safe_load(self.task["daily-task.yaml"])["spec"]["containers"][0]
        refs = {e["name"]: e["valueFrom"]["configMapKeyRef"] for e in daily["env"]
                if e["name"].startswith("REPLAY_") and "configMapKeyRef" in e.get("valueFrom", {})}
        for key in ("REPLAY_RUN_ID", "REPLAY_FIRST_CUTOFF_UTC", "REPLAY_INTERVAL_HOURS"):
            self.assertEqual(refs[key], {"name": "airflow-training", "key": key})

    def test_replay_fields(self):
        sys.path.insert(0, str(ENCORE))
        from mlops.replay_clock import ReplaySchedule
        from check_runtime import validate
        data = dict(REPLAY_RUN_ID="fixture-1", REPLAY_FIRST_CUTOFF_UTC="2019-10-01T00:00:00Z",
                    REPLAY_INTERVAL_HOURS="6", ML_REQUIRE_CUTOFF_MANIFESTS="1", MLFLOW_EXPERIMENT_ID="1")
        self.assertEqual(validate(data, ReplaySchedule).run, "fixture-1")
        for key, value in (("REPLAY_RUN_ID", ""), ("REPLAY_FIRST_CUTOFF_UTC", "2019-10-01"),
                           ("REPLAY_INTERVAL_HOURS", "5"), ("ML_REQUIRE_CUTOFF_MANIFESTS", "0"),
                           ("MLFLOW_EXPERIMENT_ID", ""), (OUTPUT, "/tmp"), (COMMIT, "old")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate({**data, key: value}, ReplaySchedule)
        for path, sha in (("ML_RECOMMENDATION_INPUT_MANIFEST", "ML_RECOMMENDATION_INPUT_SHA256"),
                          ("ML_CONVERSION_RUN_SPEC", "ML_CONVERSION_SPEC_SHA256")):
            for invalid in ({path: "fixture"}, {sha: "a"*64}, {path: "", sha: ""},
                            {path: "fixture", sha: "bad"}):
                with self.assertRaises(ValueError):
                    validate({**data, **invalid}, ReplaySchedule)
            validate({**data, path: "fixture", sha: "a"*64}, ReplaySchedule)

    def test_daily_route(self):
        pod = deployment(self.app)
        scheduler, = [c for c in pod["containers"] if c["name"] == "scheduler"]
        mount, = [m for m in scheduler["volumeMounts"] if m["name"] == "executor"]
        self.assertTrue(mount["readOnly"])
        directory = mount["mountPath"]
        self.assertEqual(self.maps[CONTROL]["AIRFLOW__KUBERNETES_EXECUTOR__POD_TEMPLATE_FILE"],
                         directory + "/" + TEMPLATE)
        volume, = [v for v in pod["volumes"] if v["name"] == "executor"]
        files = [(src["configMap"]["name"], item["key"], item["path"])
                 for src in volume["projected"]["sources"] for item in src["configMap"]["items"]]
        self.assertCountEqual(files, [(EXECUTOR, TEMPLATE, TEMPLATE), (TASK, "daily-task.yaml", "daily-task.yaml")])
        daily = yaml.safe_load(self.task["daily-task.yaml"])["spec"]["containers"][0]
        self.assertEqual((daily["name"], daily["image"]), ("base", self.task["image"]))
        self.assertRegex(daily["image"], r":airflow-task-sha-[a-f0-9]{7}@sha256:[a-f0-9]{64}$")
        replay = self.dev["airflow-dag"]["replay_automation.py"]
        self.assertIn(directory + "/daily-task.yaml", replay)
        self.assertIn("executor_config=worker(daily=True)", replay)
        self.assertIn("executor_config=worker()", replay)

    def test_external_dags(self):
        rules = yaml.safe_load((ROOT / "migration/ownership/sources.yaml").read_bytes())
        self.assertCountEqual(rules["externalConfigMaps"]["airflow"], ["airflow-dag", "airflow-training"])
        self.assertFalse({"airflow-dag", "airflow-training"} & self.maps.keys())
        dags = self.maps["airflow-managed-dags"]
        self.assertEqual(set(dags), {"common_model_retraining.py", "replay_automation.py", "rustfs_d_backup_daily.py"})
        self.assertEqual(dags, {k: self.dev["airflow-dag"][k].replace("\r\n", "\n") for k in dags})
        daily = yaml.safe_load(self.task["daily-task.yaml"])
        volume, = [v for v in daily["spec"]["volumes"] if v["name"] == "dags"]
        self.assertEqual(volume["configMap"]["name"], "airflow-managed-dags")
        for name in ("common_model_retraining.py", "replay_automation.py", "rustfs_d_backup_daily.py"):
            ast.parse(dags[name], filename=name)
        for name in ("common_model_retraining.py", "replay_automation.py"):
            self.assertIn("/opt/airflow/shared/.ml-image-release", dags[name])
        self.assertIn('get_task("request").pre_execute = wait_for_ml_release', dags["common_model_retraining.py"])


if __name__ == "__main__":
    ENCORE = Path(sys.argv.pop(1)).resolve()
    unittest.main()
