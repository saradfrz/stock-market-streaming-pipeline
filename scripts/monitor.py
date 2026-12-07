"""Follow the broker and current workload until Kubernetes reports completion."""
import json
import os
import signal
import subprocess
import sys
import time

from scripts import cluster, terminal_layout

VIEWS = ("broker", "kafka", "producer", "spark", "bronze", "silver", "gold", "csv")
LAYERS = {"bronze", "silver", "gold", "csv"}


def log_command(view, pod):
    """Build the kubectl command used to follow a selected log view."""
    base = ["kubectl", "-n", cluster.NS]
    if view == "kafka":
        return [*base, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server", "localhost:9092", "--topic", cluster.TOPIC, "--property", "print.offset=true"]
    if view == "broker":
        return [*base, "logs", "-f", "--tail=15", "kafka-0"]
    return [*base, "logs", "-f", pod, "-c", "spark" if view in LAYERS else view]


def stream(view, pod):
    """Stream and optionally filter one workload log view until exit."""
    command = log_command(view, pod)
    print(f"[{view}] following {pod if view not in ('broker', 'kafka') else 'kafka-0'}", flush=True)
    with subprocess.Popen(command, stdout=subprocess.PIPE, encoding="utf-8", errors="replace") as proc:
        for line in proc.stdout:
            if view not in LAYERS or f"[{view.upper()}]" in line:
                print(f"[{view}] {line.rstrip()}", flush=True)
        return proc.wait()


def follow(view):
    """Follow a market-session log view through a cluster credential context."""
    with cluster.connected():
        if stream(view, "job/market-session"):
            raise RuntimeError(f"{view} log stream failed")


def observe(job, uid, saving):
    """Launch log viewers and wait until a session job completes or fails."""
    windows = os.name == "nt" and sys.stdout.isatty()
    views = ["broker", "producer"] if saving else ["broker", "producer", "spark"]
    if windows and not saving:
        views += ["kafka", "bronze", "silver", "gold", "csv"]
    layout = dict(zip(views, terminal_layout.tiles(terminal_layout.work_area(), len(views)))) if windows else {}
    processes = {}
    # Each viewer inherits this run's temporary kubeconfig.
    try:
        while True:
            state = json.loads(cluster.kube("get", "job", job, "-o", "json"))
            if state["metadata"]["uid"] != uid:
                raise RuntimeError("The active job was replaced")
            pods = json.loads(cluster.kube("get", "pods", "-l", "controller-uid=" + uid, "-o", "json"))["items"]
            ready = {"broker", "kafka"}
            pod_name = ""
            if pods:
                pod = pods[0]
                pod_name = pod["metadata"]["name"]
                for container in pod.get("status", {}).get("containerStatuses", []):
                    waiting = container["state"].get("waiting")
                    if waiting is None:
                        ready.add(container["name"])
                    elif waiting.get("reason") not in {"ContainerCreating", "PodInitializing"}:
                        print(f'{container["name"]}: {waiting}', flush=True)
            for view in views:
                if view not in processes and (view in ready or view in LAYERS and "spark" in ready):
                    args = [sys.executable, "-u", "-m", "scripts.monitor", view, pod_name]
                    if windows:
                        host = os.path.join(os.environ["SystemRoot"], "System32", "conhost.exe")
                        args = [host, *args, *map(str, layout[view])]
                    processes[view] = subprocess.Popen(args, cwd=cluster.ROOT, start_new_session=os.name != "nt")
            conditions = state.get("status", {}).get("conditions", [])
            done = next((c for c in conditions if c["type"] in {"Failed", "Complete"} and c["status"] == "True"), None)
            if done:
                for view, proc in processes.items():
                    if view not in {"broker", "kafka"}:
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            pass
                if saving and pod_name and "producer" in ready:
                    print(cluster.kube("logs", pod_name, "-c", "producer", "--tail=3"), flush=True)


                if done["type"] == "Failed":
                    containers = ["producer"] if saving else ["producer", "spark"]

                    if pod_name:
                        for container in containers:
                            print(f"\n--- {container.upper()} LOGS ---", flush=True)

                            try:
                                print(
                                    cluster.kube(
                                        "logs", pod_name,
                                        "-c", container,
                                        "--tail=150"
                                    ),
                                    flush=True
                                )
                            except subprocess.CalledProcessError:
                                print(f"Unable to retrieve {container} logs.")

                    raise RuntimeError(
                        f'{job} failed: {done.get("reason", "")} - '
                        f'{done.get("message", "")}'
                    )
                print(f"{job} completed", flush=True)
                return
            time.sleep(2)
    finally:
        for proc in processes.values():
            if proc.poll() is None:
                if os.name == "nt":
                    subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True)
                else:
                    try:
                        os.killpg(proc.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
        for proc in processes.values():
            proc.wait()


if __name__ == "__main__":
    view, pod, *bounds = sys.argv[1:]
    if bounds:
        terminal_layout.place_console(f"{cluster.SYMBOL} | {view.upper()}", *map(int, bounds))
    sys.exit(stream(view, pod))
