"""Create the initial local Kustomization once, from an approved CI receipt."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import tempfile

import yaml

HERE = Path(__file__).resolve().parent
APP = HERE.parents[1] / "apps/airflow-task-release"
POD = "pod-template.yaml.txt"


def seed(candidate, commit, app=APP):
    if (candidate.get("schema") != 1 or not re.fullmatch("[0-9a-f]{40}", commit)
            or candidate.get("commit") != commit or "redeploy" in candidate):
        raise ValueError("Expected the approved CI commit")
    entry = candidate["images"]["airflow-task"]
    image = entry["image"]
    tag = "seonghyeonjo2/final-project:airflow-task-sha-" + commit[:7]
    if entry["targets"] != ["airflow-task-release"] or not re.fullmatch(
            re.escape(tag) + "@sha256:[0-9a-f]{64}", image):
        raise ValueError("Unexpected task target, tag or digest")
    source = (app / POD).read_text(encoding="utf8")
    config = (HERE / "kustomization.yaml.in").read_text(encoding="utf8")
    if source.count("__TASK_IMAGE__") != 1 or config.count("__TASK_IMAGE__") != 1:
        raise ValueError("Unexpected template")
    config = config.replace("__TASK_IMAGE__", image)
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        (folder / POD).write_bytes(source.encode())
        (folder / "kustomization.yaml").write_bytes(config.encode())
        cm, = yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", tmp]))
        if (cm["kind"] != "ConfigMap" or cm["metadata"]["name"] != "airflow-task-release"
                or set(cm["data"]) != {"image", "daily-task.yaml"} or cm["data"]["image"] != image
                or yaml.safe_load(cm["data"]["daily-task.yaml"]) !=
                yaml.safe_load(source.replace("__TASK_IMAGE__", image))):
            raise ValueError("Unexpected task release")
    with (app / "kustomization.yaml").open("xb") as out:
        out.write(config.encode())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--commit", required=True)
    args = parser.parse_args()
    seed(json.loads(args.candidate.read_bytes()), args.commit)
