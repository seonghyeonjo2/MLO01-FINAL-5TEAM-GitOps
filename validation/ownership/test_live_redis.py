"""Render GitOps inputs only. The paired Encore release still needs verify.py."""
import subprocess
import unittest

import yaml

from verify import ROOT, audit


APP = "live-redis-consumer"
HISTORY = "live-history-append-cde0bc478547"


class LiveRedis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rules = yaml.safe_load((ROOT / "migration/ownership/sources.yaml").read_bytes())
        cls.apps = cls.rules["applications"]
        cls.rendered = {}
        for app, directory in cls.apps.items():
            raw = subprocess.check_output(["kubectl", "kustomize", str(ROOT / directory)])
            cls.rendered[app] = list(yaml.safe_load_all(raw))
        cls.deployment, = cls.rendered[APP]
        cls.spec = cls.deployment["spec"]
        cls.pod = cls.spec["template"]["spec"]
        cls.worker, = cls.pod["containers"]

    def test_ownership(self):
        self.assertEqual(self.apps[APP], "apps/" + APP)
        self.assertEqual(set(self.apps.values()), {
            path.relative_to(ROOT).as_posix() for path in (ROOT / "apps").iterdir() if path.is_dir()
        })
        audit(self.rules, self.rendered)
        self.assertEqual(self.deployment["kind"], "Deployment")
        self.assertEqual(self.deployment["metadata"]["name"], APP)
        self.assertEqual(self.spec["selector"], {"matchLabels": {"app": APP}})
        self.assertEqual(self.spec["template"]["metadata"]["labels"]["app"], APP)
        self.assertEqual(self.spec["replicas"], 1)
        self.assertEqual(self.spec["strategy"], {"type": "Recreate"})

    def test_kafka_and_live_clock(self):
        self.assertEqual(self.worker["name"], "redis-consumer")
        self.assertRegex(self.worker["image"], r"^seonghyeonjo2/final-project:data06-sha-[0-9a-f]{7,40}@sha256:[0-9a-f]{64}$")
        self.assertEqual(self.worker["command"], ["python3", "-u", "/opt/data06/stream.py"])
        args = self.worker["args"]
        flags = [x for x in args if x.startswith("--")]
        self.assertEqual(len(flags), len(set(flags)))
        for flag in ("--continuous", "--redis-direct", "--live-action-clock"):
            self.assertIn(flag, flags)
        for flag, expected in {
            "--stage": "redis", "--redis-direct-offsets": "kafka", "--run-id": "$(RUN_ID)",
            "--topic": "$(ACTION_TOPIC)", "--refined-topic": "$(REFINED_TOPIC)",
            "--prediction-topic": "rec_conversion_request",
        }.items():
            self.assertEqual(args[args.index(flag) + 1], expected)
        self.assertNotIn("--redis-recovery", flags)

    def test_explicit_live_bindings(self):
        env = {v["name"]: v for v in self.worker["env"]}
        self.assertEqual(len(env), len(self.worker["env"]))
        self.assertNotIn("DATA06_REDIS_GROUP_ID", env)
        self.assertEqual(self.worker["envFrom"], [{"configMapRef": {"name": "redis-consumer-run"}}])
        live = ("RUN_ID", "ACTION_TOPIC", "REFINED_TOPIC", "DATA06_REPLAY_SPEED", "DATA06_STARTING_OFFSETS_JSON")
        for key in (*live, "DATA06_DECISION_ID_RETENTION_SECONDS"):
            source = "live-web-20261214-run" if key in live else "nov-full-20261212-run"
            ref = {"configMapKeyRef": {"name": source, "key": key}}
            self.assertEqual(env[key], {"name": key, "valueFrom": ref})
        self.assertEqual(env["DATA06_REDIS_URL"], {
            "name": "DATA06_REDIS_URL",
            "valueFrom": {"secretKeyRef": {"name": "frontend-env", "key": "REDIS_URL"}},
        })

    def test_runtime_mount(self):
        self.assertIn(HISTORY, self.rules["externalConfigMaps"]["runtimeMounts"])
        volumes = [v for v in self.pod["volumes"] if "configMap" in v]
        self.assertEqual(volumes, [{"name": "live-history", "configMap": {"name": HISTORY}}])
        mounts = [m for m in self.worker["volumeMounts"] if m["name"] == "live-history"]
        self.assertEqual(mounts, [dict(name="live-history", mountPath="/opt/data06/refined.py",
                                       subPath="refined.py", readOnly=True)])
        self.assertFalse(any(m["mountPath"] in ("/opt/data06", "/opt/data06/redis_kafka.py")
                             for m in self.worker["volumeMounts"]))


if __name__ == "__main__":
    unittest.main()
