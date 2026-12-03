# Orchestrate the lab from your own machine

The scheduler calls finite commands and uses their exit codes. Local Linux cron or WSL cron can run the lab while the machine and cron service are awake. Kafka stays in AKS between cycles. Each Spark Job exits after its assigned work. Keeping AKS provisioned still incurs node and infrastructure charges.

## Commands and dependencies

| Command after `python main.py` | Reads | Completes when |
| --- | --- | --- |
| `plan`, `create-storage`, `create` | Local Terraform state | Plan is displayed, storage is ready, or the complete platform is installed, respectively. |
| `capture --start … --end …` | Paginated NVDA IEX API on local machine | One immutable gzip JSONL archive is uploaded. Interval is start-inclusive and end-exclusive. No observations raises an error. |
| `download [file]`, `upload [file]` | Cloud archive or repo-local historical-data | All selected files pass checksum verification. |
| `ingest` | Alpaca and saved live cursor | Kafka acknowledges live observations and the cursor advances. |
| `publish FILE` | Uploaded archive, selected by filename | The producer verifies the full file, decompresses it and receives Kafka delivery acknowledgments. |
| `bronze` | Kafka topic nvda.trades | Structured Streaming drains available offsets into Bronze Delta. |
| `silver` | Bronze Delta stream | Structured Streaming validates and deduplicates newly available observations into Silver Delta. |
| `gold` | Latest committed Silver snapshot | Rolling Delta, ordinary Parquet, CSV and daily dashboard files finish writing. |
| `pipeline` | Existing Kafka backlog | Bronze, Silver, then Gold finish. |
| `live`, `replay FILE` | Live source or cloud archive | Ingest or publish followed by pipeline completes. |
| `ready`, `deploy`, `destroy` | Existing Azure resources | Readiness is printed, workload code is installed, or teardown completes. |

Stages run in dependency order on the first cycle. Run Bronze once before starting Silver. Run Silver once before starting Gold. An initialized empty upstream table is valid. Each `live`, `pipeline` and `replay` invocation selects one deployed code version for all its Jobs.

## Configure cron on Linux or WSL

Install the Linux versions of Python, Azure CLI and kubectl under the user who will own the crontab. Use a Linux clone at a path accessible to that user, for example `/home/sara/nvda`. Use the same Terraform state if you also manage the platform there. Keep the authoritative state with one operator. In WSL, enable/start the cron service for the distribution (on Ubuntu, `sudo service cron start`). WSL must stay running during the schedule.

~~~bash
cd /home/sara/nvda
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
az login --use-device-code
export ARM_SUBSCRIPTION_ID="$(az account show --query id -o tsv)"
bash scripts/cron-run.sh live
crontab -e
~~~

Add the following lines, replacing the path and subscription. The sample runs every 15 minutes during a short lab period in the scheduler host’s local clock. Disable it when the exercise ends. The wrapper sets PATH, checks readiness, shares one nonblocking file lock across stages and logs start, finish, skipped cycles and errors.

~~~cron
SHELL=/bin/bash
ARM_SUBSCRIPTION_ID=your-subscription-id
*/15 14-16 * * 1-5 /bin/bash /home/sara/nvda/scripts/cron-run.sh live >> /home/sara/nvda/cron.log 2>&1
~~~

For independent layer schedules, replace the last line with the four below. Offsets are launch opportunities. The shared lock skips an overlapping tick, and the next successful invocation drains its backlog. For a demo that must finish all layers in a single cycle, keep the first schedule, which waits for each predecessor.

~~~cron
0,30 14-16 * * 1-5 /bin/bash /home/sara/nvda/scripts/cron-run.sh ingest >> /home/sara/nvda/cron.log 2>&1
5,35 14-16 * * 1-5 /bin/bash /home/sara/nvda/scripts/cron-run.sh bronze >> /home/sara/nvda/cron.log 2>&1
12,42 14-16 * * 1-5 /bin/bash /home/sara/nvda/scripts/cron-run.sh silver >> /home/sara/nvda/cron.log 2>&1
20,50 14-16 * * 1-5 /bin/bash /home/sara/nvda/scripts/cron-run.sh gold >> /home/sara/nvda/cron.log 2>&1
~~~

Use `crontab -l` and `tail -f /home/sara/nvda/cron.log` to verify. If Azure CLI reports an expired session, sign in again as the cron user. On Windows without WSL, Task Scheduler can invoke the virtual environment’s `python.exe` with arguments `lab.py live` and the repo root as “Start in”. Set the subscription in the task environment and choose “Do not start a new instance”.

## Ordering, retries and costs

* Live fixes its upper bound at the latest completed UTC minute. The first run covers the previous two minutes. Later runs resume from `checkpoints/live/through.txt`, overlap one minute for late reports and catch up in chunks of 15 minutes. Replay preserves source event time and publishes as quickly as Kafka acknowledges. Both sources use the same topic. Use a fresh lab for an archive-only dataset.
* Bronze and Silver use independent `availableNow` triggers and checkpoints under `checkpoints/{bronze,silver}`. A duplicate publish generates a new Bronze offset. Silver persists its deduplication state across runs. There is no watermark expiry in this short lab. Keep the Kafka log, Delta data and checkpoints together. Losing retained Kafka offsets requires rebuilding from the saved archive.
* Gold uses native PySpark DataFrame windows over a pinned Silver snapshot. Spark 3.5 cannot apply this ordered analytic row window directly to an unbounded streaming DataFrame. The finite Gold calculation includes late events and windows spanning earlier micro-batches. If a success marker matches both the current Silver version and the deployed code revision, Gold skips the refresh. Otherwise a full refresh trades compute for simpler correctness on this single-symbol, short-history lab. Ten prices 1 through 10 produce mean 5.5, open 1, high 10, low 1 and close 10. A subsequent price of 11 moves the window to 2 through 11.
* A stage owns a fixed Kubernetes Job name, so a second writer for the same stage cannot start concurrently. Successful Jobs are removed after logs are printed. A failed or disconnected Job remains inspectable until ten minutes after termination. Run `kubectl -n nvda-streaming describe job run-silver` and `kubectl -n nvda-streaming logs job/run-silver` using your lab kubeconfig. An interrupted launcher can leave its current Job running. Wait for completion and automatic cleanup before retrying. A Job has a one-hour deadline.
* Run the failed stage and then its dependents, or rerun `pipeline`. A failed producer may have published part of the input. Replaying the archive is safe at the Silver trade grain. Delta commits are atomic per table. Parquet, CSV and daily files are separate outputs. Read them after Gold succeeds and rerun Gold after a partial export.
* Processing three finite Spark Jobs downloads dependencies and starts three drivers in succession. Allow several minutes, especially on the first launch. Longer intervals reduce repeated startup work. `create-storage` + `capture` + `download` avoids an AKS node for history-only sessions. Take the local backup before tearing down either form of the platform.

[Spark Structured Streaming guide](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html) · [Alpaca historical trades](https://docs.alpaca.markets/us/reference/stocktradesingle-1)
