"""Offline structural tests. No real model, credentials or cluster required."""
from datetime import date
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest

import numpy as np
import yaml

import verify


APPS = Path(__file__).resolve().parents[2] / "apps"
DAY = date(2019, 11, 1)


def render(folder, name):
    docs = yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(folder)]))
    docs = list(docs)
    spec = next(d for d in docs if d["kind"] == "Deployment")["spec"]["template"]["spec"]
    container = next(c for c in spec["containers"] if c["name"] == name)
    configs = {d["metadata"]["name"]: d.get("data", {}) for d in docs if d["kind"] == "ConfigMap"}
    env = {}
    for entry in container["env"]:
        if entry["name"].startswith("CHAT_"):
            ref = entry["valueFrom"]["configMapKeyRef"]
            env[entry["name"]] = configs[ref["name"]][ref["key"]]
    return spec, container, env


class ChatTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def seed(self, width=384):
        for name in verify.FILES:
            p = self.root / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text('{"model":"fixture"}')
        np.save(self.root / verify.VECTORS / "vectors.npy", np.ones((1, width)))
        checks = [hashlib.sha256((self.root / n).read_bytes()).hexdigest() + "  " + n for n in verify.FILES]
        (self.root / "assets.sha256").write_text("\n".join(checks))

    def test_assets(self):
        self.seed()
        verify.assets(self.root)
        (self.root / verify.MODEL / "model_int8.onnx").write_bytes(b"tamper")
        with self.assertRaises(ValueError):
            verify.assets(self.root)

    def test_dimensions(self):
        self.seed(383)
        with self.assertRaises(ValueError):
            verify.assets(self.root)

    def release(self, sessions, rate):
        info = dict(cutoff_utc="2019-11-01T00:00:00Z", window_days=7, minimum_exclusive=30, version="test")
        files = {"catalog.json.gz": [dict(id="1", attrs="", changes=[["2019-10-31T00:00:00Z","1","",""]])],
                 f"{DAY}.json.gz": dict(info=info, stats={"1": [1, 2, sessions, rate]})}
        hashes = {}
        for name, value in files.items():
            blob = gzip.compress(json.dumps(value).encode())
            (self.root / name).write_bytes(blob)
            hashes[name] = hashlib.sha256(blob).hexdigest()
        (self.root / "manifest.json").write_text(json.dumps(hashes))

    def test_dates(self):
        self.release(31, 0.2)
        verify.daily(self.root, DAY, DAY)
        with self.assertRaises(ValueError):
            verify.daily(self.root, DAY, date(2019, 11, 2))
        (self.root / "catalog.json.gz").write_bytes(b"invalid")
        with self.assertRaises(ValueError):
            verify.daily(self.root, DAY, DAY)

    def test_disclosure(self):
        self.release(30, None)
        verify.daily(self.root, DAY, DAY)
        self.release(30, 0.3)
        with self.assertRaises(ValueError):
            verify.daily(self.root, DAY, DAY)

    def test_disabled(self):
        for app, name in (("backend","fastapi"), ("frontend","django")):
            pod, _, env = render(APPS / app, name)
            self.assertEqual(env["CHAT_ENABLED"], "0")
            self.assertNotIn("chat-release", [v["name"] for v in pod["volumes"]])

    def test_mount_patch(self):
        with self.assertRaises(ValueError):
            verify.backend_patch("../bad")
        root = shutil.copytree(APPS / "backend", self.root / "backend")
        original, api, _ = render(root, "fastapi")
        (root / "chat.yaml").write_text(yaml.safe_dump(verify.backend_patch("fixture-release")))
        with (root / "kustomization.yaml").open("a", encoding="utf8") as stream:
            stream.write("\npatches:\n  - path: chat.yaml\n")
        pod, new, env = render(root, "fastapi")
        self.assertEqual(new["image"], api["image"])
        for volume in original["volumes"]:
            self.assertIn(volume, pod["volumes"])
        claim = next(v for v in pod["volumes"] if v["name"] == "chat-release")
        self.assertEqual(claim["persistentVolumeClaim"], dict(claimName="fixture-release", readOnly=True))
        mounts = {m["mountPath"]: m for m in new["volumeMounts"]}
        for key, sub in (("CHAT_ASSETS", "assets"), ("CHAT_DAILY_ROOT", "dates")):
            mount = mounts[env[key]]
            self.assertEqual(mount["subPath"], sub)
            self.assertTrue(mount["readOnly"])
        self.assertEqual(mounts[env["CHAT_LOG_DIR"]]["name"], "chat-log")
        self.assertEqual(env["CHAT_ENABLED"], "0")
