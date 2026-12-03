"""Operator entry point. Infrastructure actions are explicit and interactive."""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "workloads")]
import cluster
import watcher
from source import archive, feed

LOCAL = ROOT / "historical-data"
LAYERS = ("bronze", "silver", "gold")


def parse():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("create", "create-storage", "plan", "deploy", "ready"):
        commands.add_parser(name)
    commands.add_parser("live", help="Run a twelve-minute real-time IEX session")
    for mode in ("historical", "download-history"):
        mode_parser = commands.add_parser(mode)
        mode_parser.add_argument("--s3", required=True, help="s3://bucket/optional-prefix")
        mode_parser.add_argument("--start", required=True, type=feed.instant, help="UTC capture start")
    from scripts.monitor import VIEWS
    commands.add_parser("watch").add_argument("view", choices=VIEWS)
    destroy = commands.add_parser("destroy")
    destroy.add_argument("--include-existing-watcher", action="store_true")
    destroy.add_argument("--watcher-region", help="Original lab region when Terraform state is empty")
    maintenance = commands.add_parser("maintenance", help="Run a legacy archive or individual stage")
    utilities = maintenance.add_subparsers(dest="utility", required=True)
    for name in ("ingest", "pipeline", *LAYERS):
        utilities.add_parser(name)
    capture = utilities.add_parser("capture")
    for option in ("--start", "--end"):
        capture.add_argument(option, type=feed.instant, required=True)
    for name in ("download", "upload", "replay", "publish"):
        p = utilities.add_parser(name)
        p.add_argument("file", type=archive.checked_name, nargs=None if name in {"replay", "publish"} else "?")
    args = parser.parse_args()
    if args.action == "maintenance":
        args.action = args.utility
    return args


def infra(action):
    ps = shutil.which("pwsh") or shutil.which("powershell")
    if not ps:
        raise RuntimeError("Install PowerShell for Terraform lifecycle operations.")
    subprocess.run([ps, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                    str(ROOT / "scripts/infra.ps1"), action], check=True)


def history(args):
    os.environ.update(cluster.lake())
    if args.action == "capture":
        os.environ["ALPACA_ENV_FILE"] = str(ROOT / ".env")
        with tempfile.TemporaryDirectory() as tmp:
            archive.save(feed.events(args.start, args.end), Path(tmp))
    elif args.action == "download":
        names = ([args.file] if args.file else
                 [b.name.removeprefix("history/") for b in archive.bucket().list_blobs(name_starts_with="history/")
                  if archive.NAME.fullmatch(b.name.removeprefix("history/"))])
        for name in names:
            print(archive.download(name, LOCAL))
        print(f"Verified {len(names)} local archive(s)")
    else:
        files = [LOCAL / args.file] if args.file else sorted(LOCAL.glob("*.jsonl.gz"))
        if not files:
            raise ValueError("No archives found in historical-data/")
        for path in files:
            archive.upload(path, path.name)


def execute(args):
    action = args.action
    if action == "download-history":
        import history_s3
        return history_s3.save(args.s3, args.start)
    if action == "watch":
        from scripts.monitor import follow
        return follow(args.view)
    subscription = os.environ.get("ARM_SUBSCRIPTION_ID")
    if not subscription or cluster.az("account", "show", "--query", "id") != subscription:
        raise RuntimeError("Set ARM_SUBSCRIPTION_ID to the active subscription as shown in README.md.")
    if action in {"historical", "live"}:
        from session_launcher import launch
        from history_s3 import read_url
        url = read_url(args.s3, args.start) if action == "historical" else None
        with cluster.connected():
            return launch(action, getattr(args, "start", None), url)
    if action == "plan":
        return infra("plan")
    if action == "destroy":
        region = args.watcher_region
        if cluster.az("group", "exists", "-n", cluster.GROUP).lower() == "true":
            region = cluster.az("group", "show", "-n", cluster.GROUP, "--query", "location")
        infra("destroy")
        if region:
            watcher.cleanup(subscription, region, args.include_existing_watcher)
        elif watcher.exists():
            print("NetworkWatcherRG remains. Rerun destroy with --watcher-region ORIGINAL_REGION.")
        return
    if action in {"capture", "upload", "download"}:
        return history(args)
    if action == "ready":
        print("true" if cluster.ready() else "false")
        return
    if action in {"create", "create-storage"}:
        watcher.snapshot(subscription)
        infra("storage" if action == "create-storage" else "apply")
        if action == "create-storage":
            return
    with cluster.connected():
        if action == "create":
            return cluster.bootstrap()
        if action == "deploy":
            return cluster.bundle()
        version = cluster.kube("get", "cm", "nvda-release", "-o", "jsonpath={.data.bundle}")
        if action == "ingest":
            env = ROOT / ".env"
            if env.exists():
                secret = json.loads(cluster.kube("create", "secret", "generic", "alpaca-env",
                                                  "--from-file=.env=" + str(env), "--dry-run=client", "-o", "json"))
                cluster.apply(secret)
            else:
                cluster.kube("get", "secret", "alpaca-env", "-o", "name")
            now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            cluster.run_job("producer", ["live", now.isoformat()], version)
        elif action in {"replay", "publish"}:
            cluster.run_job("producer", ["replay", args.file], version)
        if action in {"ingest", "publish"}:
            return
        for layer in ((action,) if action in LAYERS else LAYERS):
            cluster.run_job(layer, [], version)


def main():
    execute(parse())


if __name__ == "__main__":
    main()
