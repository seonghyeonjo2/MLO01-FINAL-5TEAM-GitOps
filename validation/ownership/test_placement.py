"""Exercise scheduling and the shared storefront image without cluster access."""
from pathlib import Path
import subprocess
import unittest

import yaml


APPS = Path(__file__).resolve().parents[2] / "apps"


def pod(app):
    rendered = subprocess.check_output(["kubectl", "kustomize", str(APPS / app)])
    dep, = [doc for doc in yaml.safe_load_all(rendered)
            if doc["kind"] == "Deployment" and doc["metadata"]["name"] == app]
    return dep["spec"]["template"]["spec"]


class Placement(unittest.TestCase):
    def test_shared_web_build(self):
        frontend = pod("frontend")
        images = {c["name"]: c["image"] for c in frontend["containers"] + frontend["initContainers"]}
        cart, = pod("cart-worker")["containers"]
        self.assertRegex(images["django"], r":web-sha-[0-9a-f]{7}@sha256:[0-9a-f]{64}$")
        self.assertEqual(images["django"], images["copy-static"])
        self.assertEqual(images["django"], cart["image"])

    def test_shared_mlflow_prefers_worker_without_jenkins_volumes(self):
        spec = pod("mlflow")
        self.assertNotIn("nodeName", spec)
        self.assertNotIn("kubernetes.io/hostname", spec.get("nodeSelector", {}))
        affinity = spec["affinity"]["nodeAffinity"]
        self.assertNotIn("requiredDuringSchedulingIgnoredDuringExecution", affinity)
        preferred, = affinity["preferredDuringSchedulingIgnoredDuringExecution"]
        self.assertEqual(preferred["preference"]["matchExpressions"], [
            {"key": "kubernetes.io/hostname", "operator": "In", "values": ["k8s-03"]}])


if __name__ == "__main__":
    unittest.main()
