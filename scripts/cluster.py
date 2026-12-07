"""Publish immutable workload bundles and run finite Kubernetes Jobs."""
import base64
import hashlib
import io
import json
import os
import shutil
import subprocess
import tempfile
import time
import zipfile
from contextlib import contextmanager
from pathlib import Path

from workloads.settings import SYMBOL, TOPIC

RELEASE = "market-release-" + SYMBOL.lower()
ROOT = Path(__file__).resolve().parents[1]
NS = "market-streaming"
GROUP = "rg-market-streaming"
CLUSTER = "aks-market-streaming"
PACKAGES = ",".join(("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
                     "io.delta:delta-spark_2.12:3.2.1", "org.apache.hadoop:hadoop-azure:3.3.4"))


def call(tool, *args, data=None):
    """Run a command-line tool and return its stripped standard output."""
    proc = subprocess.run([shutil.which(tool) or tool, *args], input=data, text=True,
                          stdout=subprocess.PIPE, check=True)
    return proc.stdout.strip()


def az(*args):
    """Run Azure CLI with TSV output and return the result."""
    return call("az", *args, "--only-show-errors", "-o", "tsv")


def kube(*args, data=None):
    """Run kubectl in the market-streaming namespace."""
    return call("kubectl", "-n", NS, *args, data=data)


@contextmanager
def connected():
    """Temporarily configure kubectl credentials for the AKS cluster."""
    old = os.environ.get("KUBECONFIG")
    with tempfile.TemporaryDirectory() as tmp:
        os.environ["KUBECONFIG"] = str(Path(tmp) / "config")
        try:
            az("aks", "get-credentials", "-g", GROUP, "-n", CLUSTER, "--file", os.environ["KUBECONFIG"])
            yield
        finally:
            if old is None:
                os.environ.pop("KUBECONFIG")
            else:
                os.environ["KUBECONFIG"] = old


def apply(obj):
    """Server-side apply a Kubernetes object."""
    kube("apply", "--server-side", "--field-manager=market-streaming", "-f", "-", data=json.dumps(obj))


def alpaca_credentials():
    """Create or verify the Kubernetes Alpaca credentials secret."""
    env = ROOT / ".env"
    if env.is_file():
        apply(json.loads(kube("create", "secret", "generic", "alpaca-env",
            "--from-file=.env=" + str(env), "--dry-run=client", "-o", "json")))
    else:
        kube("get", "secret", "alpaca-env", "-o", "name")


def lake():
    """Look up the project storage account and access key."""
    account = az("storage", "account", "list", "-g", GROUP, "--query",
                 "[?tags.project=='stock-market-streaming-pipeline'].name")
    if not account or len(account.splitlines()) != 1:
        raise RuntimeError("Expected one project storage account.")
    key = az("storage", "account", "keys", "list", "-g", GROUP, "-n", account, "--query", "[0].value")
    return {"LAKE_ACCOUNT": account, "LAKE_KEY": key}


def bundle():
    """Package the workloads and deploy the active release ConfigMaps."""
    work = ROOT / "workloads"
    kube("apply", "-f", str(work / "kafka.yaml"))
    kube("rollout", "status", "statefulset/kafka", "--timeout=8m")
    kube("exec", "kafka-0", "--", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
         "localhost:9092", "--create", "--if-not-exists", "--topic", TOPIC,
         "--partitions", "1", "--replication-factor", "1")
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as z:
        for path in sorted(work.rglob("*.py")):
            z.writestr(zipfile.ZipInfo(path.relative_to(work).as_posix()), path.read_bytes())
    files = {"config.json": json.dumps({"symbol": SYMBOL}).encode(), "jobs.zip": stream.getvalue(), "spark_job.py": (work / "spark_job.py").read_bytes(),
             "requirements.txt": (work / "requirements.txt").read_bytes()}
    data = {k: base64.b64encode(v).decode() for k, v in files.items()}
    templates = {kind: job_spec(layer, args, "__BUNDLE__")
                 for kind, layer, args in (("live", "producer", ["live", "__INPUT__"]),
                                           ("replay", "producer", ["replay", "__INPUT__"]),
                                           *((stage, stage, []) for stage in ("bronze", "silver", "gold")))}
    data["jobs.json"] = base64.b64encode(json.dumps(templates).encode()).decode()
    version = "market-code-" + hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:16]
    apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": version},
           "immutable": True, "binaryData": data})
    apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": RELEASE, "labels": {"market-release": "active"}},
           "data": {"bundle": version}})
    print("Deployed", version)


def bootstrap():
    """Create the namespace and lake credentials before deploying workloads."""
    apply({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NS}})
    apply({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "lake-access"},
           "data": {k: base64.b64encode(v.encode()).decode() for k, v in lake().items()}})
    bundle()



def ready():
    """Report whether Azure infrastructure and streaming services are ready."""
    if az("group", "exists", "-n", GROUP).lower() == "false":
        return False
    status = az("aks", "list", "-g", GROUP, "--query",
                "[?name=='aks-market-streaming' && provisioningState=='Succeeded' && powerState.code=='Running'].name")
    if status != CLUSTER:
        return False
    storage = az("storage", "account", "list", "-g", GROUP, "--query",
                 "[?tags.project=='stock-market-streaming-pipeline' && provisioningState=='Succeeded'].name")
    if len(storage.splitlines()) != 1:
        return False
    with connected():
        if not kube("get", "namespace", NS, "--ignore-not-found", "-o", "name"):
            return False
        return (kube("get", "sts", "kafka", "--ignore-not-found", "-o", "jsonpath={.status.readyReplicas}") == "1"
                and bool(kube("get", "secret", "lake-access", "--ignore-not-found", "-o", "name"))
                and bool(kube("get", "cm", "-l", "market-release=active", "-o", "name")))


def job_spec(layer, args, version, module="source.publish", needs_api=False):
    """Build a Kubernetes Job specification for a producer or Spark layer."""
    producer = layer == "producer"
    live = producer and (needs_api or args[:1] == ["live"])
    volumes = [{"name": "code", "configMap": {"name": version}}]
    mounts = [{"name": "code", "mountPath": "/app", "readOnly": True}]
    if live:
        volumes.append({"name": "credentials", "secret": {"secretName": "alpaca-env"}})
        mounts.append({"name": "credentials", "mountPath": "/run/alpaca", "readOnly": True})
    if producer:
        image = "python:3.12.10-slim"
        command = ["/bin/sh", "-ec", 'pip install --disable-pip-version-check -qr /app/requirements.txt && exec python -um "$@"', "python", module, *args]
    else:
        image = "apache/spark:3.5.3-scala2.12-java17-python3-ubuntu"
        command = ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "2g",
                   "--conf", "spark.ui.enabled=false", "--conf", "spark.jars.ivy=/tmp/ivy",
                   "--packages", PACKAGES, "--py-files", "/app/jobs.zip", "/app/spark_job.py", layer]
    container = {"name": layer, "image": image, "command": command, "workingDir": "/tmp",
                 "env": [{"name": "MARKET_CONFIG", "value": "/app/config.json"},
                         {"name": "SPARK_LOCAL_IP", "value": "127.0.0.1"},
                         {"name": "PYTHONPATH", "value": "/app/jobs.zip"}],
                 "envFrom": [{"secretRef": {"name": "lake-access"}}], "volumeMounts": mounts,
                 "resources": {"requests": {"cpu": "100m" if producer else "1",
                                            "memory": "128Mi" if producer else "3Gi"},
                               "limits": {"cpu": "1" if producer else "2",
                                          "memory": "512Mi" if producer else "5Gi"}}}
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "run-" + layer},
            "spec": {"backoffLimit": 0, "activeDeadlineSeconds": 3600, "ttlSecondsAfterFinished": 600,
                     "template": {"spec": {"restartPolicy": "Never", "automountServiceAccountToken": False,
                                           "containers": [container], "volumes": volumes}}}}


def run_job(layer, args, version):
    """Create a workload job and wait for its terminal state."""
    encoded = kube("get", "cm", version, "-o", "jsonpath={.binaryData.jobs\\.json}")
    kind = args[0] if layer == "producer" else layer
    obj = json.loads(base64.b64decode(encoded))[kind]
    pod = obj["spec"]["template"]["spec"]
    pod["volumes"][0]["configMap"]["name"] = version
    pod["containers"][0]["env"].append({"name": "MARKET_RELEASE", "value": version})
    if layer == "producer":
        pod["containers"][0]["command"][-1] = args[1]
    name = obj["metadata"]["name"]
    created = json.loads(kube("create", "-f", "-", "-o", "json", data=json.dumps(obj)))
    uid = created["metadata"]["uid"]
    print(f"Started {name} ({version})", flush=True)
    while True:
        current = json.loads(kube("get", "job", name, "-o", "json"))
        if current["metadata"]["uid"] != uid:
            raise RuntimeError(f"{name} was replaced")
        conditions = current.get("status", {}).get("conditions", [])
        finished = next((c["type"] for c in conditions if c["status"] == "True" and
                         c["type"] in {"Failed", "Complete"}), None)
        if finished:
            print(kube("logs", "job/" + name, "--tail=25"))
            if finished == "Failed":
                raise RuntimeError(f"{name} failed. Inspect it before its ten-minute TTL expires.")
            kube("delete", "job", name, "--wait=true")
            return
        time.sleep(4)
