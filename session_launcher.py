"""Submit one producer and one Spark driver, sharing a session clock and four boundaries."""
import base64
import json
import time
from pathlib import Path
from uuid import uuid4

from scripts import cluster

JOB = "nvda-session"
ROOT = Path(__file__).resolve().parent


def with_status(command, name):
    script = ('status=0; "$@" || status=$?; '
              f'echo "$status" > /session-status/{name}.tmp; '
              f'mv /session-status/{name}.tmp /session-status/{name}-exit; exit "$status"')
    return ["/bin/sh", "-c", script, name, *command]


def clear_finished():
    existing = cluster.kube("get", "job", JOB, "--ignore-not-found", "-o", "json")
    if not existing:
        return
    job = json.loads(existing)
    if not any(c["type"] in {"Complete", "Failed"} and c["status"] == "True"
               for c in job.get("status", {}).get("conditions", [])):
        raise RuntimeError("A session is already running. Inspect its terminals before starting another.")
    uid = job["metadata"]["uid"]
    patch = [{"op": "test", "path": "/metadata/uid", "value": uid},
             {"op": "add", "path": "/spec/ttlSecondsAfterFinished", "value": 0}]
    cluster.kube("patch", "job", JOB, "--type=json", "-p", json.dumps(patch))
    for _ in range(60):
        if cluster.kube("get", "job", JOB, "--ignore-not-found", "-o", "jsonpath={.metadata.uid}") != uid:
            return
        time.sleep(1)
    raise RuntimeError("Previous session is still being removed. Retry in a moment.")


def launch(mode, start=None, url=None):
    clear_finished()
    version = cluster.kube("get", "cm", "nvda-release", "-o", "jsonpath={.data.bundle}")
    templates = json.loads(base64.b64decode(cluster.kube("get", "cm", version, "-o",
                                                        r"jsonpath={.binaryData.jobs\.json}")))
    job = templates["bronze"]
    pod = job["spec"]["template"]["spec"]
    source = templates["live" if mode == "live" else "replay"]["spec"]["template"]["spec"]
    spark = pod["containers"][0]
    producer = source["containers"][0]
    spark.update(name="spark", command=with_status([*spark["command"][:-1], "session"], "spark"))
    command = producer["command"]
    setup = command[2].split("&&", 1)[0]
    producer["command"] = with_status([*command[:2], setup + "&& exec python -um session.producer"], "producer")
    pod["containers"].append(producer)
    pod["volumes"][0]["configMap"]["name"] = version
    pod["volumes"].extend(v for v in source["volumes"] if v["name"] != "code")
    pod["volumes"].append({"name": "status", "emptyDir": {}})
    pod.setdefault("securityContext", {})["fsGroup"] = 185
    run_id = uuid4().hex
    for container in pod["containers"]:
        container["volumeMounts"].append({"name": "status", "mountPath": "/session-status"})
        container["env"].extend({"name": key, "value": value} for key, value in {
            "NVDA_RELEASE": version, "SESSION_MODE": mode, "SESSION_ID": run_id}.items())
    secret_name = "history-" + run_id
    if mode == "historical":
        producer["env"].append({"name": "SESSION_START", "value": start.isoformat()})
        pod["volumes"].append({"name": "history", "secret": {"secretName": secret_name}})
        producer["volumeMounts"].append({"name": "history", "mountPath": "/run/history", "readOnly": True})
    else:
        env = ROOT / ".env"
        if env.exists():
            cluster.apply(json.loads(cluster.kube("create", "secret", "generic", "alpaca-env",
                "--from-file=.env=" + str(env), "--dry-run=client", "-o", "json")))
        else:
            cluster.kube("get", "secret", "alpaca-env", "-o", "name")
    job["metadata"]["name"] = JOB
    if mode == "historical":
        job["spec"]["suspend"] = True
    result = json.loads(cluster.kube("create", "-f", "-", "-o", "json", data=json.dumps(job)))
    if mode == "historical":
        uid = result["metadata"]["uid"]
        try:
            cluster.apply({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": secret_name,
                "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": JOB, "uid": uid}]},
                "data": {"url": base64.b64encode(url.encode()).decode()}})
            cluster.kube("patch", "job", JOB, "--type=json", "-p", json.dumps([
                {"op":"test","path":"/metadata/uid","value":uid},
                {"op":"replace","path":"/spec/suspend","value":False}]))
        except Exception:
            print("Historical setup failed. Inspect the suspended nvda-session job before retrying.")
            raise
    print(f"Started {mode} session {run_id}. CSV folder: exports/nvda/runs/{run_id}/", flush=True)
