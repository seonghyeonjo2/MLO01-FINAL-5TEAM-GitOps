"""Offline ownership audit. No API requests, Secret values or manifest writes."""
import argparse
from pathlib import Path
import re
import runpy
import subprocess

import yaml


ROOT = Path(__file__).resolve().parents[2]
TASK = "airflow-task-release"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def references(node):
    if isinstance(node, list):
        for item in node:
            yield from references(item)
    elif isinstance(node, dict):
        for key, value in node.items():
            if key in ("configMap", "configMapKeyRef", "configMapRef"):
                yield value["name"]
            elif key in ("pod_template_file.yaml", "job.yaml", "daily-task.yaml"):
                yield from references(yaml.safe_load(value))
            else:
                yield from references(value)


def owners(groups):
    result = {}
    for owner, names in groups.items():
        for name in names:
            require(name not in result, "Duplicate ConfigMap owner: " + name)
            result[name] = owner
    return result


def audit(rules, rendered, pending=False):
    apps = rules["applications"]
    managed = owners(rules["configMaps"])
    external = owners(rules["externalConfigMaps"])
    require(not managed.keys() & external.keys(), "External ConfigMap claimed by GitOps")
    require(set(managed.values()) <= apps.keys(), "Unknown owner")
    require(set(rendered) == set(apps) - ({TASK} if pending else set()), "Missing application")
    seen, configs, refs = set(), set(), set()
    for app, docs in rendered.items():
        require(docs, "Empty application: " + app)
        for doc in docs:
            meta, kind = doc["metadata"], doc["kind"]
            name = meta["name"]
            require(meta.get("namespace", "default") == "default", "Unexpected namespace")
            require(kind not in ("Secret", "List", "SecretList", "Pod", "Job", "CronJob"),
                    "Unexpected resource: " + kind)
            key = (kind, name)
            require(key not in seen, "Duplicate resource: " + str(key))
            seen.add(key)
            refs.update(references(doc))
            if kind == "ConfigMap":
                logical = name
                if name not in managed:
                    logical = re.sub(r"-[a-z0-9]{10}$", "", name)
                require(managed.get(logical) == app and logical not in configs,
                        "Unexpected ConfigMap: " + name)
                configs.add(logical)
                require(not any(re.search(r"(?i)(password|private_key|access_key|token|webhook)", k)
                                for k, value in doc.get("data", {}).items()
                                if (k, value) != ("AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE",
                                                 "/opt/airflow/auth/passwords.json")), "Sensitive ConfigMap key: " + name)
    require(configs == set(managed) - ({TASK} if pending else set()), "Missing managed ConfigMap")
    missing = refs - set(external) - {name for kind, name in seen if kind == "ConfigMap"}
    if pending:
        missing.discard(TASK)
    require(not missing, "Unknown ConfigMap references: " + ", ".join(sorted(missing)))
    return len(seen), len(configs), len(refs & external.keys())


def check(root, encore, allow_unseeded=False):
    rules = yaml.safe_load((root / "migration/ownership/sources.yaml").read_bytes())
    apps = rules["applications"]
    path = encore / "infra/srcs/kubernetes/ci-cd/argocd/gitops-main.yaml"
    registered = {}
    for doc in yaml.safe_load_all(path.read_bytes()):
        name, spec = doc["metadata"]["name"], doc["spec"]
        require(doc["kind"] == "Application" and name not in registered, "Invalid Application")
        require(spec["source"] == dict(repoURL="https://github.com/seonghyeonjo2/MLO01-FINAL-5TEAM-GitOps.git",
                                       targetRevision="main", path=apps[name]), "Unexpected source: " + name)
        registered[name] = spec["source"]["path"]
    require(registered == apps and len(set(apps.values())) == len(apps), "Application mapping mismatch")
    require({p.relative_to(root).as_posix() for p in (root / "apps").iterdir() if p.is_dir()}
            == set(apps.values()), "Unowned application directory")
    rendered, pending = {}, False
    for name, directory in apps.items():
        app = root / directory
        require(app.resolve() == app and app.parent == root / "apps", "Unexpected app path")
        if name == TASK and not (app / "kustomization.yaml").exists():
            require(allow_unseeded and {p.name for p in app.iterdir()} == {"pod-template.yaml.txt"},
                    "Seed airflow-task-release with an approved digest first")
            pending = True
            continue
        rendered[name] = list(yaml.safe_load_all(subprocess.check_output(["kubectl", "kustomize", str(app)])))
    totals = audit(rules, rendered, pending)
    # Use the trusted development checkout. Do not import code from a deployment manifest.
    runtime = runpy.run_path(str(path.with_name("runtime_code.py")))
    runtime["bindings"](rendered, rules)
    return totals, pending


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("encore", type=Path)
    parser.add_argument("--allow-unseeded", action="store_true", help="Local inventory only")
    args = parser.parse_args()
    totals, partial = check(ROOT, args.encore.resolve(), args.allow_unseeded)
    print("Resources, managed ConfigMaps, external references:", totals)
    print("INCOMPLETE: airflow-task-release unseeded" if partial else "Ownership OK")
    print("Runtime mount layout only. Live ConfigMap contents and image files are unverified.")
