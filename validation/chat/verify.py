"""Check a mounted chat release offline before preparing its API volume patch."""
import argparse
import csv
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path
import re

import numpy as np
import yaml


MODEL = "week7-data03/models/multilingual-e5-small"
VECTORS = "week7-data03/v3-multilingual-e5-small"
FILES = [f"{MODEL}/{n}" for n in ("model_int8.onnx", "tokenizer.json", "revision")]
FILES += [f"{VECTORS}/{n}" for n in ("names.csv", "vectors.npy")]


def require(ok, message):
    if not ok:
        raise ValueError(message)


def checked(root, name, digest=None):
    path = root / name
    require(path.resolve().is_relative_to(root.resolve()) and path.is_file(), name)
    require(path.stat().st_size > 0, name)
    if digest is not None:
        with path.open("rb") as stream:
            require(hashlib.file_digest(stream, "sha256").hexdigest() == digest, name)
    return path


def assets(root):
    hashes = {}
    for line in checked(root, "assets.sha256").read_text(encoding="utf8").splitlines():
        if not line.strip():
            continue
        digest, name = line.split(maxsplit=1)
        name = name.removeprefix("*").removeprefix("./")
        require(name not in hashes and re.fullmatch("[0-9a-f]{64}", digest), name)
        hashes[name] = digest
    for name in FILES:
        checked(root, name, hashes.get(name, ""))
    with (root / VECTORS / "names.csv").open(encoding="utf8") as stream:
        count = sum(1 for _ in csv.reader(stream))
    matrix = np.load(root / VECTORS / "vectors.npy", mmap_mode="r", allow_pickle=False)
    require(count and matrix.shape == (count, 384) and matrix.dtype.kind == "f", "vectors")
    require(np.isfinite(matrix).all(), "invalid vector values")
    require((root / MODEL / "revision").read_text().strip(), "revision")
    require(json.loads((root / MODEL / "tokenizer.json").read_bytes()).get("model"), "tokenizer")


def daily(root, start, end):
    require(start <= end, "empty date range")
    manifest = json.loads(checked(root, "manifest.json").read_bytes())

    def read(name):
        digest = manifest.get(name)
        require(isinstance(digest, str), name)
        with gzip.open(checked(root, name, digest), "rt", encoding="utf8") as stream:
            return json.load(stream)

    rows = read("catalog.json.gz")
    require(rows and all(r["changes"] and "attrs" in r for r in rows), "catalog")
    ids = {str(row["id"]) for row in rows}
    require(len(ids) == len(rows), "duplicate product")
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        data = read(f"{day}.json.gz")
        info = data["info"]
        cutoff = datetime.fromisoformat(info["cutoff_utc"])
        require(cutoff == datetime.combine(day, datetime.min.time(), timezone.utc), str(day))
        require(info["window_days"] == 7 and info["minimum_exclusive"] == 30 and info["version"], str(day))
        stats = data["stats"]
        require(stats and stats.keys() <= ids, str(day))
        for values in stats.values():
            require(len(values) == 4, str(day))
            sessions, rate = values[2:]
            require(type(sessions) is int and sessions >= 0, str(day))
            if sessions <= 30:
                require(rate is None, "purchase rate below disclosure threshold")
            else:
                require(type(rate) in (int, float) and 0 <= rate <= 1, str(day))


def backend_patch(claim):
    require(len(claim) <= 63 and re.fullmatch("[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", claim), "claim")
    mounts = [
        dict(name="chat-release", subPath="assets", mountPath="/mnt/chat", readOnly=True),
        dict(name="chat-release", subPath="dates", mountPath="/mnt/dates", readOnly=True),
        dict(name="chat-log", mountPath="/var/log/shop-chat"),
    ]
    volumes = [
        dict(name="chat-release", persistentVolumeClaim=dict(claimName=claim, readOnly=True)),
        dict(name="chat-log", emptyDir={}),
    ]
    pod = dict(containers=[dict(name="fastapi", volumeMounts=mounts)], volumes=volumes)
    return dict(apiVersion="apps/v1", kind="Deployment", metadata=dict(name="backend"),
                spec=dict(template=dict(spec=pod)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("first", type=date.fromisoformat)
    parser.add_argument("last", type=date.fromisoformat)
    parser.add_argument("--claim", required=True)
    args = parser.parse_args()
    assets(args.root / "assets")
    daily(args.root / "dates", args.first, args.last)
    # Load the exact CPU encoder before permitting a real release patch.
    from data08.name_vectors import Encoder
    encoder = Encoder(args.root / "assets" / MODEL)
    query = np.asarray(encoder.encode(["상품"], query=True))
    require(query.shape == (1, 384) and np.isfinite(query).all(), "encoder")
    print(yaml.safe_dump(backend_patch(args.claim), sort_keys=False))


if __name__ == "__main__":
    main()
