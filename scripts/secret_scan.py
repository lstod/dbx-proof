"""Scan files, or every blob in the repo's history, for the live credentials and the owner's email.

The values are read at runtime from ~/.databrickscfg and the workspace (current-user me) and never printed;
the output is a count per kind of value.

    uv run python -m scripts.secret_scan PATH...     # files
    uv run python -m scripts.secret_scan --repo      # every blob reachable from any ref
"""

from __future__ import annotations

import argparse
import configparser
import subprocess
import sys
from pathlib import Path

from dbx.ws import client

ROOT = Path(__file__).resolve().parent.parent


def needles() -> dict[str, list[str]]:
    cfg = configparser.ConfigParser()
    cfg.read(Path.home() / ".databrickscfg")
    out: dict[str, list[str]] = {"token": [], "client_secret": [], "owner_email": []}
    for section in cfg.sections():
        if cfg[section].get("token"):
            out["token"].append(cfg[section]["token"])
        if cfg[section].get("client_secret"):
            out["client_secret"].append(cfg[section]["client_secret"])
    email = client().current_user.me().user_name
    out["owner_email"] += [email, email.split("@")[0]]
    return {k: [v for v in vals if v and len(v) >= 8] for k, vals in out.items()}


def count(blobs: list[tuple[str, bytes]], found: dict[str, list[str]]) -> dict[str, int]:
    hits = {k: 0 for k in found}
    for _, data in blobs:
        text = data.decode("utf-8", "ignore").lower()
        for kind, vals in found.items():
            hits[kind] += sum(text.count(v.lower()) for v in vals)
    return hits


def repo_blobs() -> list[tuple[str, bytes]]:
    objs = subprocess.run(["git", "rev-list", "--objects", "--all"], cwd=ROOT, capture_output=True, text=True,
                          check=True).stdout.split("\n")
    blobs = []
    for line in objs:
        if not line.strip():
            continue
        sha = line.split()[0]
        kind = subprocess.run(["git", "cat-file", "-t", sha], cwd=ROOT, capture_output=True, text=True).stdout.strip()
        if kind == "blob":
            blobs.append((sha, subprocess.run(["git", "cat-file", "-p", sha], cwd=ROOT, capture_output=True).stdout))
    msgs = subprocess.run(["git", "log", "--all", "--format=%an %ae %B"], cwd=ROOT, capture_output=True).stdout
    blobs.append(("commit messages", msgs))
    tags = subprocess.run(["git", "for-each-ref", "--format=%(contents)", "refs/tags"], cwd=ROOT,
                          capture_output=True).stdout
    blobs.append(("tag messages", tags))
    return blobs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", action="store_true")
    ap.add_argument("paths", nargs="*")
    args = ap.parse_args()
    blobs = repo_blobs() if args.repo else []
    blobs += [(p, Path(p).read_bytes()) for p in args.paths]
    hits = count(blobs, needles())
    print(f"scanned {len(blobs)} blobs/files: " + ", ".join(f"{k}={v}" for k, v in hits.items()))
    return 1 if any(hits.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
