# Stock market streaming on Azure

Run a 12-minute stock trading session on Azure Kubernetes Service (AKS). A Python producer sends Alpaca IEX trades to Kafka. Spark reads Kafka, builds Bronze, Silver and Gold Delta tables, and exports one CSV per three-minute interval.

| Mode | PowerShell command | What happens |
| --- | --- | --- |
| Manage the platform | `python main.py create` or `python main.py destroy` | Provision or remove the Azure project. |
| Run live | `python main.py live` | Subscribe to new trades for the selected symbol over the Alpaca WebSocket for 12 minutes. |
| Save history | `python main.py download-history` | Fetch trades from the 12 minutes immediately before the command starts and save a compressed JSON Lines file in Azure Blob Storage. |
| Run historical | `python main.py historical` | Upload the newest local window for the symbol when available, then read the selected window from Azure and publish its trades to Kafka at their original pace. Works after market hours. |

## 1. Open the project

Extract the ZIP into its own folder. Open PowerShell in the folder containing `main.py`. Install Python 3.11 or 3.12, Azure CLI, kubectl and Terraform 1.9 or later in the 1.x series. Open a new PowerShell window after installing tools and verify them.

```powershell
python --version
az version
kubectl version --client
terraform version
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

If PowerShell blocks activation, use `.\.venv\Scripts\python.exe` in place of `python` for the install and subsequent commands.

### Choose your stock

Edit `config.json` next to `main.py` before creating the platform. Use an uppercase US equity symbol supported by your Alpaca feed.

```json
{
  "symbol": "AAPL"
}
```

The platform uses this value for API requests, Kafka, captures, Delta tables, checkpoints, exports and the dashboard. To switch stocks later, finish the current run, edit the file, run `python main.py deploy`, then restart the dashboard. Use `download-history` to save a window for the selected stock before its first replay. Each stock keeps its own history.

**Existing Azure installation:** Extract this project into a separate directory. The infrastructure has new resource names. Keep the previous checkout and its Terraform state for managing the previous deployment. See [moving captures](docs/deployment.md#moving-captures-from-an-earlier-installation) before teardown.

## 2. Connect your accounts

Use an Azure subscription where you can provision AKS, networking and storage. Sign in and check the subscription name. If needed, select the right subscription with `az account set --subscription "YOUR-SUBSCRIPTION-ID"` before setting the variable.

```powershell
az login --use-device-code
az account show --query name -o tsv
$env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
```

For a first installation, create your local Alpaca credentials file.

```powershell
Copy-Item .env.example .env
notepad .env
```

Fill in `ALPACA_API_KEY` and `ALPACA_API_SECRET` with your Alpaca market data credentials and save. Live and download-history use these credentials. Historical replay only needs a previously saved Azure capture.

## 3. Create the platform

```powershell
python main.py create
python main.py ready
```

Review Terraform's plan and enter `yes` to apply it. Wait for `ready` to print `true`. Keep the generated `infra/terraform.tfstate` in this checkout for cleanup. For an existing cluster, follow the [deployment and upgrade guide](docs/deployment.md) using the checkout that owns its state.

## 4. Run a session

To try the complete historical path, run these commands in order in the same PowerShell window. Wait for the first command to finish.

```powershell
python main.py download-history
python main.py historical
```

Capture fixes the UTC end time before the pod starts. The blob covers the half-open interval from 12 minutes before that time up to the end time. A quiet window saves zero trades and replays as four empty intervals. To see populated output outside trading hours, replay an earlier populated capture by filename, for example `python main.py historical --capture 20261202T150000000000Z.jsonl.gz`. Use a filename that exists in your storage account.

### Replay a local capture

Place the original timestamped `.jsonl.gz` file under `historical-data/<SYMBOL>/` (for example, `historical-data/NVDA/`). From the project root, run `python main.py historical`. The launcher picks the latest local capture by the UTC timestamp in its filename, verifies it, and uploads it to `exports/<SYMBOL>/history/windows/` before submitting the replay job. With no local window, the producer uses the latest capture already in Azure. An identical blob is reused, and conflicting contents stop the replay.

To choose a specific file, pass a local path:

```powershell
python main.py historical --capture ".\historical-data\NVDA\20261202T150000000000Z.jsonl.gz"
```

Use the actual filename and symbol. To select a window stored only in Azure, pass its filename without a directory.

For incoming trades, run this command during an active IEX session.

```powershell
python main.py live
```

Interactive Windows runs tile the log terminals across the available screen area. Capture opens two side-by-side viewers on a landscape display. Streaming uses two columns and four rows. The launcher and dashboard stay in their original windows. The viewers include a broker-log window and a producer-log window. Streaming runs also open windows for Kafka records, the full Spark log, Bronze, Silver, Gold and CSV output. These last four views filter logs from the same Spark container. On Linux or in redirected output, the launcher streams the active containers into the current terminal with labels. Leave the launcher running through job completion. For diagnostics after the windows close, see [monitoring and reruns](docs/orchestration.md).

## 5. Watch the session in the local BI dashboard

Keep the pipeline running in the first PowerShell window. In a **second window**, start the React dashboard. It reads the committed Delta tables directly from Azure and refreshes every 60 seconds. You can also open it after a session finishes, while the storage account still exists.

### First-time setup

Install Node.js 22.12 or later with npm. Open the project's `stock-market-bi` folder in File Explorer, type `powershell` in the address bar and press Enter. This opens the terminal beside the dashboard's `package.json`. Keep the dashboard folder inside the project so it can read `../config.json`.

```powershell
& {
    cd stock-market-bi
    if (!(Test-Path .\package.json) -or !(Test-Path ..\config.json)) {
        throw "Open PowerShell inside the project's stock-market-bi folder."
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

### Connect this terminal to the project storage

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

### Verify read access

Run this command in the same window. A blob name or an empty list (`[]`) means the signed-in Azure CLI user can list the container. Continue to **Start the dashboard**.

```powershell
az storage blob list --account-name $env:MARKET_STORAGE_ACCOUNT --container-name data --auth-mode login --num-results 1 --query "[].name" -o json
```

If Azure reports `AuthorizationPermissionMismatch` and your user needs read access, run the block below once for this account and container. It grants **Storage Blob Data Reader** to the signed-in user. If Azure denies the role assignment, ask an administrator who can assign roles to grant your user that role on the same container. After the grant propagates, repeat the read check above.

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

### Start the dashboard

From the same `stock-market-bi` terminal, run:

```powershell
npm.cmd start
```

When the terminal prints `Open http://127.0.0.1:4173`, open that address in your browser. Keep the terminal running while you use the dashboard.

### Upgrade an existing Gold table

Finish any active session. From the project root in the signed-in pipeline terminal, run the two commands below in order. The Gold job rebuilds the table from committed Silver history and adds the rolling VWAP and window membership to existing results. Restart the dashboard with `npm.cmd start` from its folder after the job completes.

```powershell
python main.py deploy
python main.py maintenance gold
```

### Read the page during a run

| View | What to expect |
| --- | --- |
| Silver trades | Up to 100 recent validated, deduplicated trades for the configured symbol. |
| Sliding trade window | The shaded band shows the exact ten Silver trades referenced by the selected Gold row. Its dashed line is the Gold VWAP, calculated as total traded value divided by total shares. |
| Gold rolling ten-trade windows | Up to 100 committed windows for the configured symbol. Gold needs ten valid trades for the symbol and normally refreshes at three-minute input boundaries. |
| OHLC, trade count and VWAP | One candle, count and volume-weighted average price per UTC trade minute, calculated from all matching Silver trades. During replay, the horizontal axis shows the original market time. |

The dashboard reads Silver and Gold directly for the symbol in `config.json`. It includes committed trades across sessions, ordered by market event time. Replaying already deduplicated trades can leave the dashboard unchanged.

**If the page is empty**, check that you ran `live` or `historical` with a nonempty window. `download-history` only saves the capture. If Silver has rows and Gold is empty, wait for the first Gold commit and the next browser refresh. For a **403** or a failed read, inspect the dashboard terminal, confirm the selected account and check your blob data permissions.

Press **Ctrl+C** in the dashboard terminal to stop the local reader. A pipeline session in the other terminal continues running.

## 6. Find your data and clean up

In Azure portal, open **Resource groups → rg-market-streaming → the storage account → Storage browser → Blob containers**.

| Container and path | Contents |
| --- | --- |
| `exports/<SYMBOL>/history/windows/` | One compressed capture per requested window. The filename records its UTC start. |
| `data/<SYMBOL>/bronze`, `data/<SYMBOL>/silver`, `data/<SYMBOL>/gold` | Kafka records, validated and deduplicated trades, and rolling ten-trade results. |
| `exports/<SYMBOL>/runs/<run-id>/` | Four files named `interval-01.csv` through `interval-04.csv`. Each contains one-minute price bars for its interval. |

The launcher prints the run ID. The input intervals close after 3, 6, 9 and 12 minutes. Files appear after Spark finishes processing each interval and uploads it. A header-only CSV means that interval had no qualifying trades.

Download any captures or results you want to keep. From the checkout containing the original Terraform state, run:

```powershell
python main.py destroy
```

This removes the project storage, cluster and node resources after you approve the Terraform plan. The subsequent `NetworkWatcherRG` cleanup runs without a second prompt and prints the reason if shared monitoring resources remain.

## Local BI setup and diagnostics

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

## Query the Azure Delta tables in DBeaver

Use DBeaver Community on Windows to browse Bronze, Silver, and Gold and run your own SQL. DBeaver connects to a local DuckDB file that stores the view definitions. Each query reads committed Delta data from Azure Storage. You can use this connection while the dashboard is closed.

### 1. Confirm the Azure account and stock symbol

From the project root, run the following in PowerShell. If your Azure CLI session has expired, run `az login --use-device-code` first. Use the same subscription and blob read permissions as the dashboard.

```powershell
az account show --query name -o tsv
az storage account list -g rg-market-streaming --query "[?tags.project=='stock-market-streaming-pipeline'].name" -o tsv
(Get-Content .\config.json -Raw | ConvertFrom-Json).symbol
```

### 2. Open a DuckDB connection

Get the db filepath:
```powershell
$dbPath = Join-Path (Get-Location).Path 'duck-db\market.duckdb'
$dbPath
```

In DBeaver, select **Database → New Database Connection → DuckDB**. Enter the filepath, click **Finish**, and accept the JDBC driver download if prompted. Right-click the connection and choose **SQL Editor → New SQL Script**.

### 3. Authenticate and create the views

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
SELECT * FROM delta_scan('az://data/NVDA/gold');
```

Refresh the connection in **Database Navigator** and expand **main → Views**. The three views persist in the local database. After reconnecting, rerun the `LOAD` and `CREATE OR REPLACE SECRET` statements in the SQL session you use for queries.

### 4. Inspect the latest Gold windows

Each row shows the ten-trade window ending at the indicated event time. Run this query in the SQL editor to see the latest 20 windows and their volume-weighted average prices:

```sql
SELECT event_time_raw AS window_end_utc,
       symbol,
       trade_id,
       trade_count,
       mean_10,
       vwap
FROM gold
ORDER BY date_trunc('second', CAST(event_time_raw AS TIMESTAMP)) DESC,
         rpad(regexp_extract(event_time_raw, '[.]([0-9]+)', 1), 9, '0') DESC,
         trade_id DESC, exchange DESC, event_time_raw DESC
LIMIT 20;
```

For an authorization error, verify blob read access with the PowerShell command under **Verify read access** above. If only Gold is missing, check that the Gold stage has committed its first Delta table.

[DBeaver with DuckDB](https://duckdb.org/docs/current/guides/sql_editors/dbeaver) · [DuckDB Azure authentication](https://duckdb.org/docs/stable/extensions/azure)
