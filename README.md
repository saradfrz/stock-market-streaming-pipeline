# Stock market localhost BI

This standalone React app reads the existing Azure Delta tables through a local Node.js process. It works alongside the pipeline and reads rolling metrics from the Gold workload. The browser receives only the rows and minute bars needed for the page. DuckDB runs in memory and uses the Delta transaction logs to select committed files.

## Start in Windows PowerShell

Install Node.js 22.12+ and Azure CLI. Keep this folder inside the project and open PowerShell in the directory containing package.json. Use the same Azure subscription as the pipeline. Your signed-in identity needs list/read access to blobs in the project's data container (for example, Storage Blob Data Reader). An identity allowed to provision resources or list account keys may still need a separate blob data role.

```powershell
az login --use-device-code
az account show --query name -o tsv
$env:MARKET_STORAGE_ACCOUNT = az storage account list -g rg-market-streaming --query "[?tags.project=='stock-market-streaming-pipeline'].name | [0]" -o tsv
npm.cmd ci
npm.cmd start
```

Open **http://127.0.0.1:4173** and leave the terminal running. First start needs access to the npm registry and DuckDB extension repository. The Azure and Delta extensions run locally. The service listens only on loopback. If the cluster has stopped, the dashboard can still read the last committed data while the storage account exists.

## What refresh means

The browser requests a snapshot immediately and every 60 seconds. The local reader coalesces simultaneous requests and caches a successful response for 55 seconds. It reads the configured symbol's Silver and Gold tables once each. Each grid shows the latest 100 records in event-time order. The minute bars use Silver prices and sizes. The rolling charts and the sliding window use the VWAP and mean recorded by Spark in Gold. The reader matches the ten keys stored with each Gold window to the corresponding Silver trades.

Replay uses original market time. A replay of trades already in Silver can leave the charts unchanged. Silver and Gold commit independently.

## Diagnostics

- **403 when querying storage** — check the signed-in Azure user, the selected account and blob data permissions. Check storage firewall or private-network access if the role is already assigned.
- **Delta table unavailable** — run a live or historical session at least once. Capture-only mode writes an archive and never creates Bronze/Silver/Gold tables. The Node terminal logs the underlying query error.
- **Gold is empty** — check for a Gold commit after the next configured session interval. A complete window requires ten distinct Silver trades for the symbol.
- **Slow polling** — the reader loads the symbol’s committed Silver and Gold data over the network. The browser skips a tick while its previous read is pending. Previous data remains visible on a refresh failure.
- **Port 4173 in use** — stop the previous instance before starting another.

The sliding window explores the newest 100 committed Gold windows for the configured symbol. Play advances to the next available window every 750 ms. The shaded band covers its ten Silver trades and the dashed line shows its stored Gold VWAP. Previous, Next and the slider inspect a fixed snapshot. Follow latest resumes tracking new commits.

## Pipeline commands in Windows PowerShell

Open a second PowerShell window for the pipeline. Run these commands from the repository root, where `main.py` lives. Use the virtual environment with the project's Python dependencies installed. With Azure CLI signed in to the intended subscription, set:

```powershell
cd C:\projects\stock-market-streaming-pipeline
.\.venv\Scripts\Activate.ps1
$env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
```

### Platform and sessions

| Command | What it does |
| --- | --- |
| `python main.py plan` | Preview Terraform infrastructure changes. |
| `python main.py create-storage` | Provision the storage resources for the project. |
| `python main.py create` | Provision the full platform and bootstrap the cluster. |
| `python main.py ready` | Print `true` or `false` after checking the platform resources. |
| `python main.py deploy` | Publish the current workload code and configuration to AKS for subsequent jobs. |
| `python main.py live` | Stream trades for the configured symbol through Kafka and the medallion layers for one session. |
| `python main.py download-history` | Capture the preceding configured session window and save the timestamped archive in Azure for replay. |
| `python main.py historical` | Replay the newest timestamped capture in `historical-data/<SYMBOL>/`, uploading it if needed. If none exists locally, use the latest Azure window. |
| `python main.py historical --capture <path-or-filename>` | Select a specific timestamped local capture or an Azure window by filename. |
| `python main.py watch <view>` | Follow one log view. Choices are `broker`, `kafka`, `producer`, `spark`, `bronze`, `silver`, `gold`, and `csv`. |
| `python main.py destroy` | Tear down the Terraform-managed resources, including project storage, and run the regional Network Watcher cleanup. Save any data you need first. |
| `python main.py destroy --watcher-region <region>` | Supply the original Azure region for watcher cleanup when project resources or Terraform state can no longer supply it. |

Use `-h` or `--help` at any command level, for example `python main.py --help`, `python main.py maintenance --help`, or `python main.py historical --help`. Replace angle-bracket placeholders with your values.

### Maintenance commands

These are individual jobs and archive utilities. The maintenance archive commands use filenames of the form `<64 lowercase hexadecimal characters>.jsonl.gz`. The paced `historical --capture` command uses a timestamped filename such as `20261202T150000000000Z.jsonl.gz`.

| Command | What it does |
| --- | --- |
| `python main.py maintenance capture --start <UTC-start> --end <UTC-end>` | Fetch trades for the specified UTC range and save a checksum-named archive to Azure. Both flags are required. Example timestamps are `2026-12-04T15:00:00Z` and `2026-12-04T15:12:00Z`. |
| `python main.py maintenance download [file]` | Download and verify one maintenance archive in `historical-data/<SYMBOL>/`. Omit the filename to download all matching Azure maintenance archives. |
| `python main.py maintenance upload [file]` | Upload a local maintenance archive by filename. Without a filename the command attempts every local `*.jsonl.gz` in the symbol folder. Specify the checksum filename if the folder also contains timestamped session captures. |
| `python main.py maintenance publish <file>` | Publish the named Azure maintenance archive to Kafka. |
| `python main.py maintenance replay <file>` | Publish the named Azure maintenance archive to Kafka, then run Bronze, Silver, and Gold in sequence. |
| `python main.py maintenance ingest` | Run the standalone live producer to publish trades to Kafka. |
| `python main.py maintenance pipeline` | Run Bronze, Silver, and Gold in sequence against existing inputs. |
| `python main.py maintenance bronze` | Run the Kafka-to-Bronze stage. |
| `python main.py maintenance silver` | Process Bronze trades into Silver. |
| `python main.py maintenance gold` | Check the Silver version and workload release, and rebuild Gold and its exports when due. |

### Set Gold to refresh every minute

In `workloads/session/__init__.py`, set `INTERVAL_SECONDS = 60`. Keep the existing `INTERVALS` calculation. Set `DURATION = timedelta(minutes=12)` if you want twelve one-minute intervals. Run `python main.py deploy` before starting the next session. Spark checks Gold after processing Bronze and Silver for each interval, so actual visibility can lag the boundary. Each Gold row still represents a rolling window of ten trades.

### Recover from “A session is already running”

The launcher checks the Kubernetes Job `market-session`. Closing a terminal leaves the job running on AKS. From the project root, follow its Spark output:

```powershell
python main.py watch spark
```

Advancing interval numbers show that processing is progressing. To let the current run finish, wait for the job to complete and then run `python main.py historical` again. The launcher clears a completed or failed job on the next launch. Pressing **Ctrl+C** in the log viewer stops the viewer.

To inspect the job directly, connect to the project cluster and check the job and pod:

```powershell
az aks get-credentials -g rg-market-streaming -n aks-market-streaming --overwrite-existing
kubectl -n market-streaming get job market-session
kubectl -n market-streaming get pods -l job-name=market-session
```

**To deliberately cancel the current run and replay from the beginning**, use the following commands after connecting above. Deleting the job stops its pod and interrupts in-flight work. Previously committed Azure data remains available.

```powershell
kubectl -n market-streaming delete job market-session --cascade=foreground --wait=true
python main.py deploy
python main.py historical
```

The deploy step publishes local workload edits, including a new interval setting. You can skip it when rerunning the same deployed code.
