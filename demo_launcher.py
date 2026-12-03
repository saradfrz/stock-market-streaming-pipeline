"""Run from the project root after deploying the workloads."""
import argparse
import base64
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "scripts"))
import cluster


def with_status(command, name):
    # Both processes see an atomic exit status, including Python/Spark startup failures.
    return ["/bin/sh", "-c", 'status=0; "$@" || status=$?; '
            f'echo "$status" > /demo-status/{name}.tmp; '
            f'mv /demo-status/{name}.tmp /demo-status/{name}-exit; exit "$status"', name, *command]


def launch(minutes, start):
    version = cluster.kube("get", "cm", "nvda-release", "-o", "jsonpath={.data.bundle}")
    encoded = cluster.kube("get", "cm", version, "-o", r"jsonpath={.binaryData.jobs\.json}")
    templates = json.loads(base64.b64decode(encoded))
    job = templates["bronze"]
    pod = job["spec"]["template"]["spec"]
    source = templates["live"]["spec"]["template"]["spec"]
    spark = pod["containers"][0]
    producer = source["containers"][0]
    spark["name"] = "spark"
    spark["command"][-1] = "kafka_demo"
    spark["command"] = with_status(spark["command"], "spark")
    # Retain the deployed image, dependency install and secret mounts.
    cmd = producer["command"]
    install, sep, _ = cmd[2].partition("&&")
    if not sep or "source.publish" not in cmd[2]:
        raise ValueError("Unexpected producer template. Check the deployed release.")
    producer["command"] = with_status([*cmd[:2], install + "&& exec python -um kafka_demo.producer"], "producer")
    producer["env"].extend([{"name": "DEMO_MINUTES", "value": str(minutes)},
                            {"name": "DEMO_START", "value": start or ""}])
    pod["containers"].append(producer)
    for c in pod["containers"]:
        c["env"].append({"name": "NVDA_RELEASE", "value": version})
        c["volumeMounts"].append({"name": "status", "mountPath": "/demo-status"})
    pod["volumes"][0]["configMap"]["name"] = version
    pod["volumes"].extend(v for v in source["volumes"] if v["name"] != "code")
    pod["volumes"].append({"name": "status", "emptyDir": {}})
    pod.setdefault("securityContext", {})["fsGroup"] = 185
    job["metadata"]["name"] = "nvda-kafka-demo"
    job["spec"]["activeDeadlineSeconds"] = minutes * 60 + 1200
    env = ROOT / ".env"
    if env.exists():
        secret = json.loads(cluster.kube("create", "secret", "generic", "alpaca-env",
                                         "--from-file=.env=" + str(env), "--dry-run=client", "-o", "json"))
        cluster.apply(secret)
    else:
        cluster.kube("get", "secret", "alpaca-env", "-o", "name")
    cluster.kube("create", "-f", "-", data=json.dumps(job))
    print(f"Started nvda-kafka-demo on {version}. Capture duration: {minutes} minutes after Spark is ready.")


def add_arguments(parser):
    parser.add_argument("--minutes", type=int, default=30)
    parser.add_argument("--start", help="Replay historical NVDA trades starting at this ISO timestamp with offset")


def run(args):
    if args.minutes <= 0:
        raise ValueError("--minutes must be positive")
    if args.start:
        at = datetime.fromisoformat(args.start.replace("Z", "+00:00"))
        if at.tzinfo is None or at + timedelta(minutes=args.minutes) > datetime.now(timezone.utc):
            raise ValueError("Choose an elapsed historical interval and supply a UTC offset")
    with cluster.connected():
        launch(args.minutes, args.start)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_arguments(parser)
    run(parser.parse_args())
