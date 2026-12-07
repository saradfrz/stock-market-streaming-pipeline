"""Track the global watcher group separately from Terraform-owned resources."""
import json
from scripts.cluster import az, call

GROUP = "NetworkWatcherRG"


def exists():
    """Report whether the Azure Network Watcher resource group exists."""
    return az("group", "exists", "-n", GROUP).lower() == "true"


def cleanup(region):
    """Remove the Network Watcher group only when no shared resources remain."""
    if exists():
        resources = json.loads(call("az", "resource", "list", "-g", GROUP, "-o", "json"))
        vnets = json.loads(call("az", "network", "vnet", "list", "-o", "json"))
        if any(r["type"].lower() != "microsoft.network/networkwatchers" or
               r["location"].lower() != region.lower() for r in resources) or any(
                v["location"].lower() == region.lower() for v in vnets):
            print("Retained NetworkWatcherRG because shared resources or regional VNets remain.")
            return
        if resources:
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

