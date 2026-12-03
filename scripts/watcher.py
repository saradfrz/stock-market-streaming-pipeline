"""Track the global watcher group separately from Terraform-owned resources."""
import json
from pathlib import Path
from cluster import ROOT, az, call

GROUP = "NetworkWatcherRG"
BASELINE = ROOT / "infra/watcher-baseline.json"


def exists():
    return az("group", "exists", "-n", GROUP).lower() == "true"


def snapshot(subscription):
    if BASELINE.exists():
        if json.loads(BASELINE.read_text())["subscription"] != subscription:
            raise ValueError("Watcher baseline belongs to another subscription.")
        return
    # Do not infer ownership when adopting an existing lab.
    preexisting = exists() or az("group", "exists", "-n", "rg-nvda-streaming-lab").lower() == "true"
    with BASELINE.open("x") as out:
        json.dump({"subscription": subscription, "preexisting": preexisting}, out)


def cleanup(subscription, region, include_existing):
    baseline = json.loads(BASELINE.read_text()) if BASELINE.exists() else {}
    if baseline and baseline["subscription"] != subscription:
        raise ValueError("Watcher baseline belongs to another subscription.")
    if exists():
        if baseline.get("preexisting", True) and not include_existing:
            print("NetworkWatcherRG predates this deployment or has no baseline. Retained. See deploy.md.")
            return
        resources = json.loads(call("az", "resource", "list", "-g", GROUP, "-o", "json"))
        vnets = json.loads(call("az", "network", "vnet", "list", "-o", "json"))
        if any(r["type"].lower() != "microsoft.network/networkwatchers" or
               r["location"].lower() != region.lower() for r in resources) or any(
                v["location"].lower() == region.lower() for v in vnets):
            print("Retained NetworkWatcherRG because shared resources or regional VNets remain.")
            return
        if resources:
            if input(f"Remove the regional watcher in {region}? Type NetworkWatcherRG to confirm: ") != GROUP:
                print("Retained NetworkWatcherRG.")
                return
            for resource in resources:
                # Flow logs can be attached to a Network Watcher.
                logs = json.loads(call("az", "network", "watcher", "flow-log", "list",
                                       "--location", region, "-o", "json"))
                monitors = json.loads(call("az", "network", "watcher", "connection-monitor", "list",
                                           "--location", region, "-o", "json"))
                if logs or monitors:
                    print("Retained NetworkWatcherRG because network monitoring resources exist.")
                    return
                az("resource", "delete", "--ids", resource["id"])
        if json.loads(call("az", "resource", "list", "-g", GROUP, "-o", "json")):
            print("Retained nonempty NetworkWatcherRG.")
            return
        az("group", "delete", "-n", GROUP, "--yes")
        print("Removed empty NetworkWatcherRG.")
    BASELINE.unlink(missing_ok=True)
