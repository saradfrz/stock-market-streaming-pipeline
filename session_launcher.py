"""Submit one producer and one Spark driver, sharing a session clock and four boundaries."""
import json
import time
from uuid import uuid4

from scripts import cluster, monitor

JOB = "market-session"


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


def launch(mode, end, capture=None):
    clear_finished()
    version = cluster.kube("get", "cm", cluster.RELEASE, "-o", "jsonpath={.data.bundle}")
    needs_api = mode != "historical"
    if needs_api:
        cluster.alpaca_credentials()
    saving = mode == "download-history"
    module = "source.capture" if saving else "session.producer"
    job = cluster.job_spec("producer", [], version, module, needs_api=needs_api)
    pod = job["spec"]["template"]["spec"]
    producer = pod["containers"][0]
    job["metadata"]["name"] = JOB
    run_id = uuid4().hex
    if saving:
        producer["env"].append({"name": "CAPTURE_END", "value": end.isoformat()})
    else:
        spark = cluster.job_spec("session", [], version)["spec"]["template"]["spec"]["containers"][0]
        spark["name"] = "spark"
        pod["containers"].append(spark)
        pod["securityContext"] = {"fsGroup": 185}
        pod["volumes"].append({"name": "status", "emptyDir": {}})
        for container in pod["containers"]:
            container["command"] = with_status(container["command"], container["name"])
            container["volumeMounts"].append({"name": "status", "mountPath": "/session-status"})
            container["env"].extend({"name": key, "value": value} for key, value in {
                "MARKET_RELEASE": version, "SESSION_MODE": mode, "SESSION_ID": run_id}.items())
        if capture:
            producer["env"].append({"name": "CAPTURE_NAME", "value": capture})
        print(f"CSV destination: exports/{cluster.SYMBOL}/runs/{run_id}/", flush=True)
    created = json.loads(cluster.kube("create", "-f", "-", "-o", "json", data=json.dumps(job)))
    print(f"Started {mode}, job {JOB}", flush=True)
    monitor.observe(JOB, created["metadata"]["uid"], saving)
