"""Submit producer and Spark containers for continuous live or finite replay sessions."""
import gzip
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import time
from uuid import uuid4

from scripts import cluster, monitor

JOB = "market-session"


def with_status(command, name):
    """Wrap a container command so it records its exit status to a shared volume."""
    script = ('status=0; "$@" || status=$?; '
              f'echo "$status" > /session-status/{name}.tmp; '
              f'mv /session-status/{name}.tmp /session-status/{name}-exit; exit "$status"')
    return ["/bin/sh", "-c", script, name, *command]


def clear_finished():
    """Remove a completed session job or fail if an active one is present."""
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


def prepare_capture(requested):
    """Resolve and upload a capture window for a historical session."""
    from source.capture import FILENAME, PREFIX
    from session import DURATION
    from source.feed import instant

    folder = Path(__file__).resolve().parent / "historical-data" / cluster.SYMBOL
    if requested:
        path = Path(requested).expanduser()
        if path.parent == Path(".") and not path.is_file():
            path = folder / path
    else:
        candidates = sorted(folder.glob("????????T????????????Z.jsonl.gz"))
        if not candidates:
            return None  # The producer selects the latest Azure window.
        path = candidates[-1]
    try:
        start = datetime.strptime(path.name, FILENAME).replace(tzinfo=timezone.utc)
    except ValueError:
        raise ValueError("Use a timestamped window from download-history, e.g. 20261202T150000000000Z.jsonl.gz.") from None
    if not path.is_file():
        if requested == path.name:
            return requested  # An explicit Azure-only window.
        raise FileNotFoundError(path)

    from azure.core.exceptions import ResourceExistsError
    from azure.storage.blob import BlobClient

    end = start + DURATION
    count = 0
    previous = start
    with path.open("rb") as source:
        checksum = hashlib.file_digest(source, "sha256").hexdigest()
        source.seek(0)
        with gzip.GzipFile(fileobj=source) as records:
            for count, line in enumerate(records, 1):
                event = json.loads(line)
                timestamp = instant(event["trade"]["t"])
                if event["symbol"] != cluster.SYMBOL or not previous <= timestamp < end:
                    raise ValueError(f"{path.name}: invalid symbol, order or timestamp at record {count}")
                previous = timestamp
        source.seek(0)
        lake = cluster.lake()
        blob = BlobClient("https://" + lake["LAKE_ACCOUNT"] + ".blob.core.windows.net",
                          "exports", PREFIX + path.name, credential=lake["LAKE_KEY"])
        try:
            blob.upload_blob(source, overwrite=False, metadata={"start": start.isoformat(),
                             "end": end.isoformat(), "count": str(count), "sha256": checksum})
            print(f"Uploaded {path.name} to exports/{PREFIX} ({count} trades)", flush=True)
        except ResourceExistsError:
            remote = hashlib.sha256()
            for chunk in blob.download_blob().chunks():
                remote.update(chunk)
            if remote.hexdigest() != checksum:
                raise ValueError(f"A different file already exists at exports/{PREFIX}{path.name}") from None
            print(f"Using identical capture in exports/{PREFIX}{path.name}", flush=True)
    return path.name


def launch(mode, end, capture=None):
    """Create the Kubernetes job resources for a market session mode."""
    # Stop stale session work and identify the deployed workload bundle.
    clear_finished()
    version = cluster.kube("get", "cm", cluster.RELEASE, "-o", "jsonpath={.data.bundle}")
    # Historical sessions need a resolved capture; live and download modes need API credentials.
    if mode == "historical":
        capture = prepare_capture(capture)
    needs_api = mode != "historical"
    if needs_api:
        cluster.alpaca_credentials()
    # Download-history only runs the capture producer; other modes also run Spark.
    saving = mode == "download-history"
    module = "source.capture" if saving else "session.producer"
    job = cluster.job_spec("producer", [], version, module, needs_api=needs_api)
    pod = job["spec"]["template"]["spec"]
    producer = pod["containers"][0]
    job["metadata"]["name"] = JOB
    # All containers in an interactive session share this unique run identifier.
    run_id = uuid4().hex
    if saving:
        # The capture producer receives a fixed end time so scheduling cannot shift the window.
        producer["env"].append({"name": "CAPTURE_END", "value": end.isoformat()})
    else:
        # Combine the producer and Spark containers in one pod and give Spark shared file access.
        spark = cluster.job_spec("session", [], version)["spec"]["template"]["spec"]["containers"][0]
        spark["name"] = "spark"
        pod["containers"].append(spark)
        pod["securityContext"] = {"fsGroup": 185}
        pod["volumes"].append({"name": "status", "emptyDir": {}})
        for container in pod["containers"]:
            # Record container exits and expose a shared status directory for coordination.
            container["command"] = with_status(container["command"], container["name"])
            container["volumeMounts"].append({"name": "status", "mountPath": "/session-status"})
            container["env"].extend({"name": key, "value": value} for key, value in {
                "MARKET_RELEASE": version, "SESSION_MODE": mode, "SESSION_ID": run_id}.items())
        if capture:
            # Tell the producer which exported historical window to replay.
            producer["env"].append({"name": "CAPTURE_NAME", "value": capture})
        if mode == "live":
            job["spec"].pop("activeDeadlineSeconds", None)
    # Submit the job and observe the producer, Spark, and broker until completion.
    created = json.loads(cluster.kube("create", "-f", "-", "-o", "json", data=json.dumps(job)))
    print(f"Started {mode}, job {JOB}", flush=True)
    try:
        monitor.observe(JOB, created["metadata"]["uid"], saving)
    except KeyboardInterrupt:
        print("Stopping the active session...", flush=True)
        cluster.kube("delete", "job", JOB, "--ignore-not-found=true", "--wait=true")
        print("Session stopped.", flush=True)
