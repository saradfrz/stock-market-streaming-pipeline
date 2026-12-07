"""Operator entry point. Infrastructure actions are explicit and interactive."""
import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "workloads"))
from scripts import cluster, watcher
from source import archive, feed

LOCAL = ROOT / "historical-data" / cluster.SYMBOL
LAYERS = ("bronze", "silver", "gold")


def parse():
    """Parse command-line arguments and normalize maintenance subcommands."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("create", "create-storage", "plan", "deploy", "ready"):
        commands.add_parser(name)
    commands.add_parser("live", help="Stream real-time IEX trades until stopped with Ctrl+C")
    commands.add_parser("download-history", help="Save the preceding configured duration to Azure")
    historical = commands.add_parser("historical", help="Replay a saved Azure window through Kafka")
    historical.add_argument("--capture", help="Local timestamped window path or Azure filename (default: latest local window for the symbol, otherwise latest in Azure)")
    from scripts.monitor import VIEWS
    commands.add_parser("watch").add_argument("view", choices=VIEWS)
    destroy = commands.add_parser("destroy")
    destroy.add_argument("--watcher-region", help="Original project region when Terraform state is empty")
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
    """Run a Terraform infrastructure action through the PowerShell script."""
    ps = shutil.which("pwsh") or shutil.which("powershell")
    if not ps:
        raise RuntimeError("Install PowerShell for Terraform lifecycle operations.")
    subprocess.run([ps, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                    str(ROOT / "scripts/infra.ps1"), action], check=True)


def history(args):
    """Execute archive capture, download, or upload operations."""
    os.environ.update(cluster.lake())
    if args.action == "capture":
        os.environ["ALPACA_ENV_FILE"] = str(ROOT / ".env")
        with tempfile.TemporaryDirectory() as tmp:
            archive.save(feed.events(args.start, args.end), Path(tmp))
    elif args.action == "download":
        names = ([args.file] if args.file else
                 [b.name.removeprefix(archive.PREFIX) for b in archive.bucket().list_blobs(name_starts_with=archive.PREFIX)
                  if archive.NAME.fullmatch(b.name.removeprefix(archive.PREFIX))])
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
    """Dispatch a parsed operator command to its infrastructure or workload action."""
    action = args.action
    end = datetime.now(timezone.utc)
    if action == "watch":
        from scripts.monitor import follow
        return follow(args.view)
    subscription = os.environ.get("ARM_SUBSCRIPTION_ID")
    if not subscription or cluster.az("account", "show", "--query", "id") != subscription:
        raise RuntimeError("Set ARM_SUBSCRIPTION_ID to the active subscription as shown in README.md.")
    if action in {"historical", "live", "download-history"}:
        from session_launcher import launch
        with cluster.connected():
            return launch(action, end, getattr(args, "capture", None))
    if action == "plan":
        return infra("plan")
    if action == "destroy":
        region = args.watcher_region
        if cluster.az("group", "exists", "-n", cluster.GROUP).lower() == "true":
            region = cluster.az("group", "show", "-n", cluster.GROUP, "--query", "location")
        infra("destroy")
        if region:
            watcher.cleanup(region)
        elif watcher.exists():
            print("NetworkWatcherRG remains. Rerun destroy with --watcher-region ORIGINAL_REGION.")
        return
    if action in {"capture", "upload", "download"}:
        return history(args)
    if action == "ready":
        print("true" if cluster.ready() else "false")
        return
    if action in {"create", "create-storage"}:
        infra("storage" if action == "create-storage" else "apply")
        if action == "create-storage":
            return
    with cluster.connected():
        if action == "create":
            return cluster.bootstrap()
        if action == "deploy":
            return cluster.bundle()
        version = cluster.kube("get", "cm", cluster.RELEASE, "-o", "jsonpath={.data.bundle}")
        if action == "ingest":
            cluster.alpaca_credentials()
            now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            cluster.run_job("producer", ["live", now.isoformat()], version)
        elif action in {"replay", "publish"}:
            cluster.run_job("producer", ["replay", args.file], version)
        if action in {"ingest", "publish"}:
            return
        for layer in ((action,) if action in LAYERS else LAYERS):
            cluster.run_job(layer, [], version)


def main():
    """Parse operator arguments and execute the requested action."""
    execute(parse())


if __name__ == "__main__":
    main()
