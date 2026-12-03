"""Read Kafka records or follow a single layer of the active Spark driver."""
import json
import shutil
import subprocess
import time
from scripts import cluster

VIEWS = ("kafka", "bronze", "silver", "gold", "csv")


def follow(view):
    with cluster.connected():
        base = [shutil.which("kubectl") or "kubectl", "-n", cluster.NS]
        if view == "kafka":
            subprocess.run([*base, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-console-consumer.sh",
                            "--bootstrap-server", "localhost:9092", "--topic", "nvda.trades",
                            "--property", "print.offset=true", "--property", "print.key=true"], check=True)
            return
        print(f"Watching {view}. Waiting for nvda-session and its Spark container...", flush=True)
        for _ in range(600):
            name = cluster.kube("get", "pods", "-l", "job-name=nvda-session", "-o",
                                "jsonpath={.items[*].metadata.name}")
            if name:
                names = name.split()
                pod = names[-1]
                result = cluster.kube("get", "pod", pod, "--ignore-not-found", "-o", "json")
                statuses = json.loads(result)["status"].get("containerStatuses", []) if result else []
                if any(c["name"] == "spark" and ("running" in c["state"] or "terminated" in c["state"])
                       for c in statuses):
                    break
            time.sleep(2)
        else:
            raise RuntimeError("Timed out waiting for Spark. Check kubectl get pods.")
        tag = "[" + view.upper() + "]"
        with subprocess.Popen([*base, "logs", "-f", pod, "-c", "spark"], stdout=subprocess.PIPE,
                              encoding="utf-8", errors="replace") as proc:
            for line in proc.stdout:
                if tag in line:
                    print(line.rstrip(), flush=True)
            if proc.wait():
                raise RuntimeError("Spark log stream ended with an error")
