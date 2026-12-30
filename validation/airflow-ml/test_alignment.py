"""Offline comparison of two local Airflow trees. Does not import or run DAGs."""
import ast
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import unittest

import yaml
from verify import COMMIT, CONFIG, EXECUTOR, RELEASE, TEMPLATE, config_maps, pair, project_dags
from check_runtime import MATERIAL_KEYS, REPLAY_FIELDS, unique_fields, validate

ROOT = Path(__file__).resolve().parents[2]
CONTROL = "airflow-control-config"
TASK = "airflow-task-release"
OUTPUT = "ML_RETRAINING_OUTPUT_ROOT"


def render(path):
    return list(yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(path)])))


def deployment(docs):
    obj, = [doc for doc in docs if doc["kind"] == "Deployment" and doc["metadata"]["name"] == "airflow"]
    return obj["spec"]["template"]["spec"]


def fingerprint(spec, config):
    # Upgradeable image and ML revision are independently checked by pair() and test_control.
    obj = json.loads(json.dumps([spec, config]))
    obj[1].pop(COMMIT, None)
    for c in obj[0].get("initContainers", []) + obj[0]["containers"]:
        c.pop("image")
        for entry in c.get("env", []):
            if entry["name"] == COMMIT:
                entry.pop("value")
    return hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()


class Alignment(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = render(ROOT / "apps/airflow")
        cls.dags = ENCORE / "infra/srcs/kubernetes/airflow/dags"
        cls.maps = config_maps(cls.app)
        cls.baseline = json.loads((Path(__file__).with_name("structure.json")).read_bytes())
        cls.task = config_maps(render(ROOT / "apps" / TASK))[TASK]

    def test_control(self):
        pod = deployment(self.app)
        images = {c["name"]: c["image"] for c in pod["initContainers"] + pod["containers"]}
        self.assertEqual(set(images), {"migrate", "api", "scheduler", "dag-processor"})
        self.assertEqual(len(set(images.values())), 1)
        self.assertRegex(images["api"], r"^seonghyeonjo2/final-project:airflow-control-sha-[a-f0-9]{7}@sha256:[a-f0-9]{64}$")
        self.assertEqual(fingerprint(pod, self.maps[CONTROL]), self.baseline["control"])
        self.assertEqual(self.maps[CONTROL]["AIRFLOW__CORE__EXECUTOR"], "KubernetesExecutor")

    def test_training(self):
        release = self.maps[RELEASE]
        pair(release)
        config = self.maps[CONFIG]
        self.assertEqual(config[OUTPUT], "/opt/airflow/shared/retraining")
        self.assertEqual(config[COMMIT], release["gitCommit"])
        worker = yaml.safe_load(self.maps[EXECUTOR][TEMPLATE])
        base = worker["spec"]["containers"][0]
        self.assertEqual((base["name"], base["image"]), ("base", release["image"]))
        self.assertEqual([e["value"] for e in base["env"] if e["name"] == COMMIT], [release["gitCommit"]])
        self.assertEqual(fingerprint(worker["spec"], config), self.baseline["executor"])
        self.assertEqual(base["resources"]["limits"]["memory"], "10Gi")
        self.assertEqual(base["resources"]["requests"]["memory"], "7Gi")

    def test_runtime_ownership(self):
        sys.path.insert(0, str(ENCORE / "infra/srcs/kubernetes/ci-cd/argocd"))
        from airflow_policy import RUNTIME_FIELDS
        external = RUNTIME_FIELDS["airflow-training"] | {"ML_REQUIRE_CUTOFF_MANIFESTS"} | MATERIAL_KEYS
        for name in (CONFIG, CONTROL):
            self.assertFalse(external.intersection(self.maps[name]))
        controller = deployment(self.app)
        worker = yaml.safe_load(self.maps[EXECUTOR][TEMPLATE])["spec"]
        for spec in (controller, worker):
            shared, = [v for v in spec["volumes"] if v["name"] == "shared"]
            self.assertEqual(shared["persistentVolumeClaim"]["claimName"], "airflow-shared")
            for c in spec.get("initContainers", []) + spec["containers"]:
                refs = [e for e in c["envFrom"] if "configMapRef" in e]
                names = [CONFIG, CONTROL, "airflow-training"] if spec is controller else [CONFIG, "airflow-training"]
                self.assertEqual(refs, [{"configMapRef": {"name": name}} for name in names])
                self.assertFalse((external | {OUTPUT}).intersection(e["name"] for e in c.get("env", [])))
                mount, = [v for v in c["volumeMounts"] if v["name"] == "shared"]
                self.assertEqual(mount["mountPath"], "/opt/airflow/shared")
        daily = yaml.safe_load(self.task["daily-task.yaml"])["spec"]["containers"][0]
        self.assertFalse(daily.get("envFrom"))
        self.assertTrue(MATERIAL_KEYS.isdisjoint(item["name"] for item in daily["env"]))
        refs = [e for e in daily["env"] if e["name"].startswith("REPLAY_")]
        self.assertCountEqual(refs, [{"name": k, "valueFrom": {"configMapKeyRef": {"name": "airflow-training", "key": k}}}
                                     for k in REPLAY_FIELDS])

    def test_replay_fields(self):
        sys.path.insert(0, str(ENCORE))
        from mlops.replay_clock import ReplaySchedule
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

    def test_rendered_split_mounts(self):
        from pathlib import PurePosixPath
        from types import SimpleNamespace
        dag = ast.parse(self.maps["airflow-managed-dags"]["replay_automation.py"])
        funcs = [f for f in dag.body if isinstance(f, ast.FunctionDef)
                 and f.name in {"export_mounts", "publisher_env"}]
        env = {"ML_REPLAY_COLLECT_CONFIG": "/opt/airflow/shared/retraining/plans/fixture-2.json"}
        scope = dict(os=SimpleNamespace(environ=env), PurePosixPath=PurePosixPath,
                     k8s=SimpleNamespace(V1VolumeMount=dict, V1EnvVar=dict))
        exec(compile(ast.Module(body=funcs, type_ignores=[]), "<dag-helpers>", "exec"), scope)
        history = "retraining/input/nov-full-20261212"
        mounts = scope["export_mounts"]
        self.assertNotIn(history, [m["sub_path"] for m in mounts("fixture-2")])
        env["TRAINING_SOURCE"] = "/opt/airflow/shared/" + history
        paths = {m["sub_path"]: m["read_only"] for m in mounts("fixture-2")}
        self.assertTrue(paths[history])
        self.assertFalse(paths["retraining/input/fixture-2"])
        base = SimpleNamespace(env=[])
        scope["publisher_env"](base)
        pinned = {e["name"]: e["value"] for e in base.env}
        self.assertEqual(pinned["ML_EXPECTED_TRAINING_SOURCE"], env["TRAINING_SOURCE"])
        self.assertEqual(pinned["TRAINING_SOURCE"], env["TRAINING_SOURCE"])
        self.assertEqual(pinned["ML_EXPECTED_COLLECT_CONFIG"], env["ML_REPLAY_COLLECT_CONFIG"])

    def test_split_history_is_opt_in_and_separate(self):
        sys.path.insert(0, str(ENCORE))
        from mlops.replay_clock import ReplaySchedule
        history = "nov-full-20261212"
        root = "/opt/airflow/shared/retraining"
        def settings(run):
            catalog = f"{root}/exports/{run}"
            path = f"{catalog}/_ml/{run}/HH/materials.json"
            return dict(REPLAY_RUN_ID=run, REPLAY_FIRST_CUTOFF_UTC="2019-11-27T00:00:00Z",
                        REPLAY_INTERVAL_HOURS="6", ML_REQUIRE_CUTOFF_MANIFESTS="1", MLFLOW_EXPERIMENT_ID="1",
                        ML_REPLAY_AUTO_EXPORT="1", ML_REPLAY_CATALOG_ROOT=catalog,
                        ML_REPLAY_MATERIALS_PATH=path, ML_REPLAY_MATERIALS_SHA256_PATH=path + ".sha256",
                        ML_REPLAY_COLLECT_CONFIG=f"{root}/plans/{run}.json", TRAINING_SOURCE=f"{root}/input/{history}")

        new = settings("fixture-2")
        validate(new, ReplaySchedule)
        validate(dict(settings(history), TRAINING_SOURCE=""), ReplaySchedule)
        no_plan = new.copy()
        del no_plan["ML_REPLAY_COLLECT_CONFIG"]
        for invalid in (settings(history), no_plan, dict(new, TRAINING_SOURCE=root + "/input/other"),
                        dict(new, ML_REPLAY_AUTO_EXPORT="0"), dict(new, ML_EXPECTED_TRAINING_SOURCE=""),
                        dict(new, ML_EXPECTED_COLLECT_CONFIG="")):
            with self.subTest(keys=list(invalid)), self.assertRaises(ValueError):
                validate(invalid, ReplaySchedule)

    def test_materials_match_jenkins(self):
        sys.path[:0] = [str(ENCORE), str(ENCORE / "infra/srcs/kubernetes/ci-cd/argocd")]
        from mlops.replay_clock import ReplaySchedule
        import policy_checks
        path = "/opt/airflow/shared/retraining/fixture/list.json"
        base = dict(REPLAY_RUN_ID="fixture-1", REPLAY_FIRST_CUTOFF_UTC="2019-11-27T00:00:00Z",
                    REPLAY_INTERVAL_HOURS="6", ML_REQUIRE_CUTOFF_MANIFESTS="1", MLFLOW_EXPERIMENT_ID="1")
        catalog = "/opt/airflow/shared/retraining/exports/fixture-1"
        incoming = catalog + "/_ml/fixture-1/HH/materials.json"
        auto = dict(base, ML_REPLAY_AUTO_EXPORT="1", ML_REPLAY_CATALOG_ROOT=catalog,
                    ML_REPLAY_MATERIALS_PATH=incoming, ML_REPLAY_MATERIALS_SHA256_PATH=incoming + ".sha256")
        plan = "/opt/airflow/shared/retraining/plans/fixture-1.json"
        collecting = dict(auto, ML_REPLAY_COLLECT_CONFIG=plan)
        validate(collecting, ReplaySchedule)
        self.assertTrue(policy_checks.runtime_valid(collecting))
        for bad in (dict(base, ML_REPLAY_COLLECT_CONFIG=plan),
                    dict(auto, ML_REPLAY_COLLECT_CONFIG=plan.replace("fixture-1", "other"))):
            self.assertFalse(policy_checks.runtime_valid(bad))
            with self.assertRaises(ValueError):
                validate(bad, ReplaySchedule)
        validate(auto, ReplaySchedule)
        self.assertTrue(policy_checks.runtime_valid(auto))
        for key in ("REPLAY_RUN_ID", "ML_REPLAY_CATALOG_ROOT", "ML_REPLAY_MATERIALS_SHA256_PATH",
                    "ML_REPLAY_DATA_PATH", "ML_REPLAY_POLICY_PATH", "ML_REPLAY_AUTO_EXPORT"):
            invalid = {**auto, key: "other"}
            self.assertFalse(policy_checks.runtime_valid(invalid))
            with self.assertRaises(ValueError):
                validate(invalid, ReplaySchedule)
        source = dict(base, ML_REPLAY_MATERIALS_PATH=path)
        marker = dict(source, ML_REPLAY_MATERIALS_SHA256_PATH=path + ".sha256")
        fixed = dict(source, ML_REPLAY_MATERIALS_SHA256="a"*64)
        shared = dict(fixed, ML_CONVERSION_RUN_SPEC="/opt/airflow/shared/conversion/spec.json",
                      ML_RECOMMENDATION_INPUT_MANIFEST="/opt/airflow/shared/rec/input.json",
                      ML_CONVERSION_SPEC_SHA256="1"*64, ML_RECOMMENDATION_INPUT_SHA256="2"*64,
                      ML_REPLAY_MATERIALS_PATH="/opt/airflow/shared/replay/list.json")
        for data in (base, marker, fixed, shared):
            self.assertTrue(policy_checks.runtime_valid(data))
            self.assertEqual(validate(data, ReplaySchedule).run, "fixture-1")
        invalid = [source, dict(base, ML_REPLAY_MATERIALS_SHA256="a"*64),
                   dict(base, ML_REPLAY_MATERIALS_SHA256_PATH=path), {**marker, **fixed},
                   dict(marker, ML_REPLAY_MATERIALS_SHA256=""), dict(fixed, ML_REPLAY_MATERIALS_SHA256_PATH=""),
                   dict(fixed, ML_REPLAY_MATERIALS_SHA256="a"*63), dict(fixed, ML_REPLAY_MATERIALS_SHA256="A"*64),
                   dict(marker, ML_REPLAY_MATERIALS_SHA256_PATH=path), dict(marker, REPLAY_INTERVAL_HOURS="12"),
                   dict(fixed, REPLAY_FIRST_CUTOFF_UTC="2019-10-01T00:00:00Z")]
        for bad in ("", "file", "/tmp/list", "/opt/airflow/shared/retraining", "/opt/airflow/shared/retraining-2/x",
                    path + "/../x", path + "\\x", path + " ", path + "\n", path + "/x", "//opt/airflow/shared/file"):
            invalid.append(dict(marker, ML_REPLAY_MATERIALS_SHA256_PATH=bad))
        for number, data in enumerate(invalid):
            with self.subTest(case=number):
                with self.assertRaises(ValueError):
                    validate(data, ReplaySchedule)
                self.assertFalse(policy_checks.runtime_valid(data))

    def test_materials_cli_redacts_values(self):
        data = dict(REPLAY_RUN_ID="fixture-1", REPLAY_FIRST_CUTOFF_UTC="2019-11-27T00:00:00Z",
                    REPLAY_INTERVAL_HOURS="6", ML_REQUIRE_CUTOFF_MANIFESTS="1", MLFLOW_EXPERIMENT_ID="1",
                    ML_REPLAY_MATERIALS_PATH="/opt/airflow/shared/retraining/private-fixture",
                    ML_REPLAY_MATERIALS_SHA256_PATH="/opt/airflow/shared/retraining/private-fixture.sha256")
        for valid in (True, False):
            if not valid:
                data["ML_REPLAY_MATERIALS_SHA256_PATH"] = ""
            result = subprocess.run([sys.executable, "-B", str(Path(__file__).with_name("check_runtime.py")),
                                     str(ENCORE)], input=json.dumps(data), text=True, capture_output=True)
            self.assertEqual(result.returncode == 0, valid)
            self.assertNotIn("private-fixture", result.stdout + result.stderr)

    def test_run_namespace_and_executor_settings(self):
        sys.path.insert(0, str(ENCORE))
        from mlops.replay_clock import ReplaySchedule
        data = dict(REPLAY_RUN_ID="a", REPLAY_FIRST_CUTOFF_UTC="2019-10-01T00:00:00Z",
                    REPLAY_INTERVAL_HOURS="6", ML_REQUIRE_CUTOFF_MANIFESTS="1", MLFLOW_EXPERIMENT_ID="1")
        for run in ("base", "current", "-x", "x-", "x"*64):
            with self.subTest(run=run), self.assertRaises(ValueError):
                validate({**data, "REPLAY_RUN_ID": run}, ReplaySchedule)
        for run in ("a", "a-b", "z"*63):
            self.assertEqual(validate({**data, "REPLAY_RUN_ID": run}, ReplaySchedule).run, run)
        for key in ("AIRFLOW__CORE__EXECUTOR", "AIRFLOW__KUBERNETES_EXECUTOR__POD_TEMPLATE_FILE",
                    "AIRFLOW__KUBERNETES_EXECUTOR__MULTI_NAMESPACE_MODE",
                    "AIRFLOW__KUBERNETES_EXECUTOR__MULTI_NAMESPACE_MODE_NAMESPACE_LIST"):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "managed fields"):
                validate({**data, key: "unexpected"}, ReplaySchedule)

    def test_replay_keys_are_required_and_unique(self):
        sys.path.insert(0, str(ENCORE))
        from mlops.replay_clock import ReplaySchedule
        missing = dict.fromkeys(REPLAY_FIELDS, "")
        for key in REPLAY_FIELDS:
            with self.subTest(key=key):
                with self.assertRaisesRegex(ValueError, key):
                    validate({k: "unprinted" for k in missing if k != key}, ReplaySchedule)
                with self.assertRaisesRegex(ValueError, key):
                    validate(missing, ReplaySchedule)
                with self.assertRaisesRegex(ValueError, "Duplicate runtime key"):
                    unique_fields([(key, "first"), (key, "second")])

    def test_dag_projections_preserve_external_files(self):
        worker = yaml.safe_load(self.maps[EXECUTOR][TEMPLATE])["spec"]
        for pod in (deployment(self.app), worker):
            volume, = [v for v in pod["volumes"] if v["name"] == "dags"]
            self.assertIn("projected", volume)
            project_dags(pod)
            for container in pod["containers"]:
                mount, = [m for m in container["volumeMounts"] if m["name"] == "dags"]
                self.assertEqual(mount, {"name": "dags", "mountPath": "/opt/team-dags", "readOnly": True})
        daily = yaml.safe_load(self.task["daily-task.yaml"])["spec"]
        volume, = [v for v in daily["volumes"] if v["name"] == "dags"]
        self.assertEqual(volume["configMap"], {
            "name": "airflow-managed-dags",
            "items": [{"key": "replay_automation.py", "path": "replay_automation.py"}]})

    def test_cutover_preserves_trials(self):
        from copy import deepcopy
        sys.path.insert(0, str(ENCORE / "infra/srcs/kubernetes/ci-cd/argocd"))
        import gitops_cutover as cutover

        external = {key: "trial-only" for key in cutover.EXTERNAL_DAGS}
        training = dict(REPLAY_RUN_ID="fixture-1", REPLAY_FIRST_CUTOFF_UTC="2019-10-01T00:00:00Z",
                        REPLAY_INTERVAL_HOURS="6", ML_REQUIRE_CUTOFF_MANIFESTS="1", MLFLOW_EXPERIMENT_ID="1")
        docs = deepcopy(self.app)
        for name, data in (("airflow-dag", external), ("airflow-training", training), (TASK, self.task)):
            docs.append(dict(kind="ConfigMap", metadata=dict(name=name), data=data))
        from verify import TRIAL_DAGS, TRIAL_FILES
        for name, keys in (("trial-279-dag-source", TRIAL_DAGS), ("trial-279-templates", TRIAL_FILES)):
            docs.append(dict(kind="ConfigMap", metadata=dict(name=name), data=dict.fromkeys(keys, "external")))
        live = {"kind": "List", "items": docs}

        def issues():
            return cutover.compare("airflow", live, self.app)

        self.assertEqual(issues(), [])
        for key in sorted(external):
            with self.subTest(key=key):
                saved = external.pop(key)
                self.assertIn("airflow.missing." + key, issues())
                external[key] = saved

        for doc in docs[-2:]:
            key = next(iter(doc["data"]))
            saved = doc["data"].pop(key)
            self.assertIn("airflow.missing." + key, issues())
            doc["data"][key] = saved
        pod = deployment(docs)
        scheduler, = [c for c in pod["containers"] if c["name"] == "scheduler"]
        dags, = [v for v in pod["volumes"] if v["name"] == "dags"]
        # Actual pre-cutover scheduler projects both entire external ConfigMaps.
        dags["projected"] = {"defaultMode": 420, "sources": [
            {"configMap": {"name": "airflow-dag"}}, {"configMap": {"name": "trial-279-dag-source"}}]}
        template, = [v for v in pod["volumes"] if v["name"] == "trial-279-templates"]
        template["configMap"] = {"defaultMode": 420, "name": "trial-279-templates"}
        external.update(self.maps["airflow-managed-dags"])
        self.assertEqual(set(issues()), {"airflow.projection.dags"})
        external["common_model_retraining.py"] = "stale"
        self.assertIn("airflow.dag-content.common_model_retraining.py", issues())
        external.update(self.maps["airflow-managed-dags"])
        mode = "AIRFLOW__KUBERNETES_EXECUTOR__MULTI_NAMESPACE_MODE"
        flags = [e for e in scheduler["env"] if e["name"] == mode + "_NAMESPACE_LIST"]
        self.assertEqual(len(flags), 1)
        flags[0]["value"] = "default,fixture"
        before = deepcopy(live)
        self.assertTrue({"airflow.trial-279-templates", "airflow.trial-279-dag-source",
                         "airflow.trial-279-namespaces"}.issubset(issues()))
        self.assertEqual(live, before)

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
        replay = self.maps["airflow-managed-dags"]["replay_automation.py"]
        self.assertIn(directory + "/daily-task.yaml", replay)
        self.assertIn("executor_config=worker(daily=True)", replay)
        self.assertIn("executor_config=worker()", replay)

    def test_external_dags(self):
        rules = yaml.safe_load((ROOT / "migration/ownership/sources.yaml").read_bytes())
        self.assertCountEqual(rules["externalConfigMaps"]["airflow"], ["airflow-dag", "airflow-training",
                                                              "trial-279-dag-source", "trial-279-templates"])
        self.assertFalse({"airflow-dag", "airflow-training"} & self.maps.keys())
        dags = self.maps["airflow-managed-dags"]
        self.assertEqual(set(dags), {"common_model_retraining.py", "replay_automation.py", "rustfs_d_backup_daily.py"})
        self.assertEqual(dags, {k: (self.dags / k).read_text(encoding="utf8") for k in dags})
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
