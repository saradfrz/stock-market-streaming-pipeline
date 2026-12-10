# Market Pulse — Stock market streaming pipeline

Market Pulse turns individual US equity trades into price and volume metrics. A Python producer sends live Alpaca IEX trades or replays a saved session through Kafka on Azure Kubernetes Service (AKS). Spark preserves the incoming records in Bronze, validates and deduplicates trades in Silver, and writes overlapping event-time windows to Gold in Delta Lake. A local React dashboard reads Gold through Node.js and DuckDB.

[View the portfolio presentation](https://saradfrz.github.io/portfolio/presentations/stock-market-streaming.html) · [Explore the Gold aggregation](workloads/gold/build.py) · [Read the session implementation](workloads/session/build.py)

| Timing | Default | What it controls |
| --- | --- | --- |
| Input session | 20 minutes | Duration of live ingestion or paced historical replay. Spark can finish later. |
| Producer interval | 15 seconds | After Kafka acknowledges an interval, Spark can drain Bronze, Silver, and Gold in order using checkpointed `availableNow` queries. A drain can include later records already available. |
| Gold window | 60 seconds, sliding every 15 seconds | Each row summarizes one symbol and event-time window. Adjacent windows overlap, so adding their volumes would double-count trades. |
| BI refresh | 60 seconds | DuckDB reads the latest 100 committed Gold windows. While a read is pending, React checks the local API for progress every three seconds. |

![Architecture](img/arquitecture.png)

![Azure Architecture](img/az-architecture.png)

## 1. Prerequisites

Use Windows PowerShell, Python, Azure CLI, Terraform, and kubectl. For the dashboard, install Node.js 22.12+ with npm. Have an Azure subscription for the deployment and Alpaca credentials with IEX trade access.

**First run.** Use one PowerShell window at the repository root for sections 2–3. Keep the platform available and use a second window for section 4. Run teardown only after inspecting the results and saving any data you want to keep. Section 6 is a shortcut for an already-configured dashboard.

## 2. Configure the execution

### 2.1 Choose your stock
Edit `config.json` next to `main.py` before creating the platform. Use an uppercase US equity symbol supported by your Alpaca feed.
```json
{
  "symbol": "AAPL"
}
```

### 2.2 Provision and run
From the repository root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r workloads/requirements.txt
az login --use-device-code
$env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
```

For the first deployment, confirm the subscription and register the Azure resource providers. Run the entire block in the same PowerShell window.
```
az account show --query "{Subscription:name, ID:id}" -o table

$providers = @(
    "Microsoft.Compute",
    "Microsoft.Network",
    "Microsoft.Storage",
    "Microsoft.ContainerService",
    "Microsoft.ManagedIdentity"
)
foreach ($provider in $providers) {
    az provider register --namespace $provider --wait
    if ($LASTEXITCODE -ne 0) { throw "Registration failed for $provider" }
}
```


Create the local credentials file from the template if it does not already exist.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```

Fill in `ALPACA_API_KEY` and `ALPACA_API_SECRET` in the root `.env`. Keep credentials and Terraform state out of version control. Then provision the platform.

```powershell
python main.py create
```

If the environment already exists, preserve the original state and run `python main.py deploy` to publish the revised code without recreating the environment.
Choose one mode per execution:

Execute in live mode
```powershell
python main.py live
```

Execute in historical mode
```powershell
python main.py download-history
python main.py historical
```

The live producer holds one WebSocket open for the configured input session. Run it during an active IEX session to see incoming trades. Historical mode works outside market hours if the saved capture contains trades. Both modes finish after the final Spark drain and export.

To process available Silver data separately, use `python main.py maintenance gold`. See [bounded streaming and checkpoint behavior](workloads/BOUNDED_STREAMING.md) and [dashboard setup](#4-watch-the-session-in-the-local-bi-dashboard).

### 2.3 Optional teardown after you finish

```powershell
python main.py destroy
```

**Skip teardown if you are continuing to replay or BI setup.** This command removes managed resources and their data. Preserve required files first and use the checkout containing the original Terraform state.

## 3. Run a session

To try the historical path, run these commands in order in the same PowerShell window. Wait for the first command to finish.

```powershell
python main.py download-history
python main.py historical
```

The launcher fixes the UTC end time before the capture pod starts. By default the capture covers the preceding 20 minutes and excludes the end instant. A quiet window can contain zero trades. To see populated output outside market hours, select an earlier populated capture, for example `python main.py historical --capture 20261202T150000000000Z.jsonl.gz`. Use a filename that exists in your storage account.

### 3.1 Replay a local capture

Place the original timestamped `.jsonl.gz` file under `historical-data/<SYMBOL>/` (for example, `historical-data/NVDA/`). From the project root, run `python main.py historical`. The launcher selects the latest local capture by the UTC timestamp in its filename, verifies it, and uploads it to `exports/<SYMBOL>/history/windows/` before submitting the replay job. Without a local window, the producer uses the latest capture already in Azure. An identical blob is reused, and conflicting contents stop the replay.

To choose a specific file, pass a local path:

```powershell
python main.py historical --capture ".\historical-data\NVDA\20261202T150000000000Z.jsonl.gz"
```

Use the actual filename and symbol. To select a window stored only in Azure, pass the filename without a directory.

For live input instead of replay, run `python main.py live` during an active IEX session.

## 4. Watch the session in the local BI dashboard

Keep the pipeline running in the first PowerShell window. In a **second window**, start the React dashboard. It reads only the committed `gold_streaming` Delta table directly from Azure, refreshing every 60 seconds. OHLC, volume, VWAP, the latest-window VWAP, and the Gold records table use this same source. No separate transaction-log listing is performed; DuckDB resolves Delta metadata internally. You can also open it after a session finishes, while the storage account still exists.

### 4.1 First-time setup

Install Node.js 22.12 or later with npm. Open PowerShell at the repository root (the folder containing `config.json`) or in `stock-market-bi`. The commands below detect either starting directory and move to the dashboard folder, where `package.json` is located. Keep `stock-market-bi` inside the project so it can read `../config.json`.

```powershell
& {
    if (!(Test-Path .\package.json) -and (Test-Path .\stock-market-bi\package.json)) {
        Set-Location .\stock-market-bi
    }
    if (!(Test-Path .\package.json) -or !(Test-Path ..\config.json)) {
        throw "Run this from the repository root or its stock-market-bi folder."
    }
    $env:Path = "$env:ProgramFiles\nodejs;$env:Path"
    node --version
    npm.cmd --version
    if (Test-Path .\package-lock.json) {
        npm.cmd ci
    } else {
        npm.cmd install
    }
    if ($LASTEXITCODE -ne 0) { throw "Dependency installation failed. Check the npm output above." }
}
```

### 4.2 Connect this terminal to project storage

Run this block in the dashboard terminal each time you open a new window. Check the displayed subscription against the one used for `python main.py create`. To switch subscriptions, run `az account set --subscription "YOUR-SUBSCRIPTION-ID"` and repeat the block.

```powershell
& {
    $env:MARKET_STORAGE_ACCOUNT = $null
    az account show --query "{Subscription:name, ID:id}" -o table
    if ($LASTEXITCODE -ne 0) { throw "Run az login --use-device-code and repeat this block." }
    $env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
    if ($LASTEXITCODE -ne 0 -or !$env:ARM_SUBSCRIPTION_ID) { throw "Could not identify the subscription." }

    $names = @(az storage account list -g rg-market-streaming --query "[].name" -o tsv)
    if ($LASTEXITCODE -ne 0) { throw "Check the Azure CLI error above and the selected subscription." }
    if ($names.Count -eq 0) { throw "No storage account found in rg-market-streaming. Check the deployment and subscription." }

    $selected = $names[0]
    if ($names.Count -gt 1) {
        $names
        $selected = Read-Host "Enter the pipeline storage account name from the list"
        if ($selected -notin $names) { throw "The selected account is not in rg-market-streaming." }
    }
    $env:MARKET_STORAGE_ACCOUNT = $selected
    Write-Host "Dashboard storage account: $env:MARKET_STORAGE_ACCOUNT"
}
```

### 4.3 Verify read access

Run this command in the same window. A blob name or an empty list (`[]`) means the signed-in Azure CLI user can list the container. Continue to **Start the dashboard**.

```powershell
az storage blob list --account-name $env:MARKET_STORAGE_ACCOUNT --container-name data --auth-mode login --num-results 1 --query "[].name" -o json
```

If Azure reports `AuthorizationPermissionMismatch` and your user needs read access, run the block below once for this account and container. It grants **Storage Blob Data Reader** to the signed-in user. If Azure denies the role assignment, ask an administrator who can assign roles to grant that role to your user on the same container. After the grant propagates, repeat the read check above.

```powershell
& {
    if (!$env:MARKET_STORAGE_ACCOUNT) { throw "Run the storage connection block in this window first." }
    $storageId = az storage account show --name $env:MARKET_STORAGE_ACCOUNT --resource-group rg-market-streaming --query id -o tsv
    if ($LASTEXITCODE -ne 0 -or !$storageId) { throw "Could not resolve the storage account ID." }

    $userId = az ad signed-in-user show --query id -o tsv
    if ($LASTEXITCODE -ne 0 -or !$userId) { throw "Could not identify the signed-in Azure CLI user." }

    $scope = "$storageId/blobServices/default/containers/data"
    az role assignment create --assignee-object-id $userId --assignee-principal-type User --role "Storage Blob Data Reader" --scope $scope
}
```

### 4.4 Start the dashboard

From the same terminal, run this block. It accepts either the repository root or the `stock-market-bi` folder:

```powershell
if (!(Test-Path .\package.json) -and (Test-Path .\stock-market-bi\package.json)) {
    Set-Location .\stock-market-bi
}
if (!(Test-Path .\package.json)) {
    throw "Run this from the repository root or its stock-market-bi folder."
}
npm.cmd start
```

When the terminal prints `Open http://127.0.0.1:4173`, open that address in your browser. Keep the terminal running while you use the dashboard.

### 4.5 Troubleshoot an empty dashboard

Open http://127.0.0.1:4173/api/snapshot in your browser while the dashboard server is running. HTTP 202 indicates that the initial read is still running; after a read finishes, the endpoint returns the latest completed snapshot (including a Gold warning, if present). The dashboard retains previous successful rows if Gold temporarily fails.

In PowerShell, from `stock-market-bi`, verify the Gold transaction-log path:

```powershell
$symbol = (Get-Content ..\config.json -Raw | ConvertFrom-Json).symbol
az storage blob list --account-name $env:MARKET_STORAGE_ACCOUNT --container-name data --auth-mode login --prefix "$symbol/gold_streaming/_delta_log/" --query "[].name" -o tsv
```

Gold requires a committed Delta transaction log. If it is missing, inspect the Spark session and confirm the configured symbol and output path. Do not delete storage or checkpoints to fix BI. The dashboard refreshes every 60 seconds and retains the last successful Gold snapshot during a query. Remote reads do not overlap. The browser checks the local API every three seconds only while a read is running, without starting another Azure query; otherwise, it schedules the next refresh for 60 seconds after the previous cycle began. The dashboard shows the time of the last successful read in local time. Each read retrieves the latest 100 Gold windows; this is snapshot polling, not an incremental reader. Data becomes visible only after Spark commits it and DuckDB finishes reading it. A slow query may take longer than 60 seconds.

Run `node --test` to test the local refresh and reader logic with mocked storage.

### 4.6 Refresh Gold from committed Silver

Finish any active session. In the signed-in pipeline terminal, publish the workload and then process available Silver records using the Gold checkpoint. Gold writes the complete aggregate result and exports a snapshot for the committed version. If changing the stateful aggregation on an existing deployment, review the [checkpoint migration notes](workloads/BOUNDED_STREAMING.md) first. Restart the dashboard with `npm.cmd start` from its folder after the job completes.

```powershell
python main.py deploy
python main.py maintenance gold
```

### 4.7 Read the page during a run

| View | What to expect |
| --- | --- |
| OHLC | Open, high, low, and close within each overlapping 60-second event-time window. |
| Volume | Total shares traded within each window. |
| VWAP | Sum of price times size divided by total shares. The header shows the latest window’s VWAP. |
| Gold records | Up to 100 windows with UTC boundaries, trade count, volume, mean price, VWAP, and OHLC. |

Replay preserves original market timestamps. Replaying the same trades can leave the charts unchanged after Silver deduplicates them.

**If the page is empty**, check that you ran `live` or `historical` with a nonempty window. `download-history` only saves the capture. If Silver has rows and Gold is empty, wait for the first Gold commit and the next browser refresh. For a **403** or a failed read, inspect the dashboard terminal, confirm the selected account and check your blob data permissions.

Press **Ctrl+C** in the dashboard terminal to stop the local reader. A pipeline session in the other terminal continues running.

## 5. Find your data and clean up

In Azure portal, open **Resource groups → rg-market-streaming → the storage account → Storage browser → Blob containers**.

| Container and path | Contents |
| --- | --- |
| `exports/<SYMBOL>/history/windows/` | One compressed capture per requested window. The filename records its UTC start. |
| `data/<SYMBOL>/bronze` | Raw Kafka records. |
| `data/<SYMBOL>/silver` | Validated and deduplicated trades. |
| `data/<SYMBOL>/gold_streaming` | Delta aggregates keyed by symbol, window start, and window end. |
| `exports/<SYMBOL>/datamarts/gold-time-windows/source-gold-version=<N>.csv` | Ordered snapshot of the committed Gold version. |
| `checkpoints/<SYMBOL>/` | Spark query progress and state, plus the last successful Gold export marker. |

Download any captures or results you want to keep. From the checkout containing the original Terraform state, run:

```powershell
python main.py destroy
```

This removes the project storage, cluster and node resources after you approve the Terraform plan. The subsequent `NetworkWatcherRG` cleanup runs without a second prompt and prints the reason if shared monitoring resources remain.

## 6. Local BI setup and diagnostics

Use section 4 for a first-time setup or to diagnose access errors. The shortcut below starts the same local React dashboard once Azure access and the project storage account are configured.

### 6.1 Start in Windows PowerShell

Install Node.js 22.12+ and Azure CLI. Keep this folder inside the project and open PowerShell in the directory containing package.json. Use the same Azure subscription as the pipeline. Your signed-in identity needs list/read access to blobs in the project's data container (for example, Storage Blob Data Reader). An identity allowed to provision resources or list account keys may still need a separate blob data role.

```powershell
az login --use-device-code
az account show --query name -o tsv
$env:MARKET_STORAGE_ACCOUNT = az storage account list -g rg-market-streaming --query "[?tags.project=='stock-market-streaming-pipeline'].name | [0]" -o tsv
npm.cmd ci
npm.cmd start
```

Open **http://127.0.0.1:4173** and leave the terminal running. First start needs access to the npm registry and DuckDB extension repository. The Azure and Delta extensions run locally. The service listens only on loopback. If the cluster has stopped, the dashboard can still read the last committed data while the storage account exists.

### 6.2 What refresh means

The dashboard requests a Gold snapshot on startup. The local reader allows one remote read at a time and retains the last completed result. See section 4.5 for polling and timing details.

Replay uses original market time. A replay of trades already in Silver can leave the charts unchanged. Silver and Gold commit independently.

### 6.3 Diagnostics

- **403 when querying storage** — check the signed-in Azure user, the selected account and blob data permissions. Check storage firewall or private-network access if the role is already assigned.
- **Delta table unavailable** — run a live or historical session at least once. Capture-only mode writes an archive and never creates Bronze/Silver/Gold tables. The Node terminal logs the underlying query error.
- **Gold is empty** — Confirm that the selected symbol had trades in the capture and that Silver and Gold completed. A single valid trade can contribute to multiple Gold windows.
- **Slow polling** — Check the dashboard terminal and the last successful read time. DuckDB reads Gold over the network. Azure reads do not overlap.
- **Port 4173 in use** — stop the previous instance before starting another.

Use the UTC window boundaries in the Gold table to match a chart point to the corresponding Delta row.

## 7. Pipeline commands in Windows PowerShell

Open a second PowerShell window for the pipeline. Run these commands from the repository root, where `main.py` lives. Use the virtual environment with the project's Python dependencies installed. With Azure CLI signed in to the intended subscription, set:

```powershell
cd C:\projects\stock-market-streaming-pipeline
.\.venv\Scripts\Activate.ps1
$env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
```

### 7.1 Platform and sessions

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

### 7.2 Maintenance commands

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
| `python main.py maintenance gold` | Process available Silver records into Gold and export the committed Gold version if needed. |

### 7.3 Optionally change the session interval

The defaults in `workloads/session/__init__.py` are `INTERVAL_SECONDS = 15` and a 20-minute duration. For a one-minute producer interval, set `INTERVAL_SECONDS = 60` and keep the existing `INTERVALS` calculation. For a twelve-minute input session, also set `DURATION = timedelta(minutes=12)`. Run `python main.py deploy` before the next session. These settings control producer boundaries. Gold window length and slide are defined independently in `workloads/gold/build.py`, and BI refresh is configured in `stock-market-bi/snapshot.js`.

### 7.4 Recover from “A session is already running”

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

## 8. Query the Azure Delta tables in DBeaver

Use DBeaver Community on Windows to browse Bronze, Silver, and Gold and run your own SQL. DBeaver connects to a local DuckDB file that stores the view definitions. Each query reads committed Delta data from Azure Storage. You can use this connection while the dashboard is closed.

### 8.1 Confirm the Azure account and stock symbol

From the project root, run the following in PowerShell. If your Azure CLI session has expired, run `az login --use-device-code` first. Use the same subscription and blob read permissions as the dashboard.

```powershell
az account show --query name -o tsv
az storage account list -g rg-market-streaming --query "[?tags.project=='stock-market-streaming-pipeline'].name" -o tsv
(Get-Content .\config.json -Raw | ConvertFrom-Json).symbol
```

### 8.2 Open a DuckDB connection

Get the db filepath:
```powershell
$dbPath = Join-Path (Get-Location).Path 'duck-db\market.duckdb'
$dbPath
```

In DBeaver, select **Database → New Database Connection → DuckDB**. Enter the filepath, click **Finish**, and accept the JDBC driver download if prompted. Right-click the connection and choose **SQL Editor → New SQL Script**.

### 8.3 Authenticate and create the views

Replace `YOUR_STORAGE_ACCOUNT` with the storage account name printed above. Execute the following as a SQL script in DBeaver. The Azure extension uses your existing Azure CLI login.

```sql
INSTALL azure;
INSTALL delta;
LOAD azure;
LOAD delta;

CREATE OR REPLACE SECRET market_storage (
    TYPE azure,
    PROVIDER credential_chain,
    CHAIN 'cli',
    ACCOUNT_NAME 'YOUR_STORAGE_ACCOUNT'
);
```

After the pipeline has written the Delta tables, run the following once. Replace `NVDA` with your configured symbol, preserving its case.

```sql
CREATE OR REPLACE VIEW bronze AS
SELECT * FROM delta_scan('az://data/NVDA/bronze');

CREATE OR REPLACE VIEW silver AS
SELECT * FROM delta_scan('az://data/NVDA/silver');

CREATE OR REPLACE VIEW gold AS
SELECT * FROM delta_scan('az://data/NVDA/gold_streaming');
```

Refresh the connection in **Database Navigator** and expand **main → Views**. The three views persist in the local database. After reconnecting, rerun the `LOAD` and `CREATE OR REPLACE SECRET` statements in the SQL session you use for queries.

### 8.4 Inspect the latest Gold windows

Each row covers one symbol and one event-time window. Query the latest 20 windows in the SQL editor.

```sql
SELECT symbol, window_start, window_end, trade_count, volume,
       mean_price, vwap, open, high, low, close
FROM gold
ORDER BY window_end DESC, symbol
LIMIT 20;
```

For an authorization error, verify blob read access with the PowerShell command under **Verify read access** above. If only Gold is missing, check that the Gold stage has committed its first Delta table.

[DBeaver with DuckDB](https://duckdb.org/docs/current/guides/sql_editors/dbeaver) · [DuckDB Azure authentication](https://duckdb.org/docs/stable/extensions/azure)

## License

See [LICENSE](LICENSE) and [NOTICE](NOTICE) for licensing and attribution.
