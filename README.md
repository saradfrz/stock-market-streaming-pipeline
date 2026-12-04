# Stock market streaming on Azure

Run a 12-minute stock trading session on Azure Kubernetes Service (AKS). A Python producer sends Alpaca IEX trades to Kafka. Spark reads Kafka, builds Bronze, Silver and Gold Delta tables, and exports one CSV per three-minute interval.

| Mode | PowerShell command | What happens |
| --- | --- | --- |
| Manage the platform | `python main.py create` or `python main.py destroy` | Provision or remove the Azure project. |
| Run live | `python main.py live` | Subscribe to new trades for the selected symbol over the Alpaca WebSocket for 12 minutes. |
| Save history | `python main.py download-history` | Fetch trades from the 12 minutes immediately before the command starts and save a compressed JSON Lines file in Azure Blob Storage. |
| Run historical | `python main.py historical` | Read the latest saved window from Azure and publish its trades to Kafka at their original pace. Works after market hours. |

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

For incoming trades, run this command during an active IEX session.

```powershell
python main.py live
```

Interactive Windows runs tile the log terminals across the available screen area. Capture opens two side-by-side viewers on a landscape display. Streaming uses two columns and four rows. The launcher and dashboard stay in their original windows. The viewers include a broker-log window and a producer-log window. Streaming runs also open windows for Kafka records, the full Spark log, Bronze, Silver, Gold and CSV output. These last four views filter logs from the same Spark container. On Linux or in redirected output, the launcher streams the active containers into the current terminal with labels. Leave the launcher running through job completion. For diagnostics after the windows close, see [monitoring and reruns](docs/orchestration.md).

## 5. Watch the session in the local BI dashboard

Keep the pipeline running in the first PowerShell window. In a **second window**, start the React dashboard. It reads the committed Delta tables directly from Azure and refreshes every 60 seconds. You can also open it after a session finishes, while the storage account still exists.

### First-time setup

1. Open the included `stock-market-bi` folder in File Explorer. Type `powershell` in the address bar and press Enter. Keep this folder inside the project so its reader can load the root `config.json`.
2. Install Node.js **22.12 or later** with npm. If you just installed it, reopen the terminal in the same folder. Your Azure CLI user needs read access to the blobs in the project’s `data` container. **Storage Blob Data Reader** is sufficient for the data reads.
3. Check the tools and install the dashboard dependencies once:

```powershell
node --version
npm.cmd --version
npm.cmd ci
```

### Start the dashboard

In the dashboard terminal, run the following commands. Azure CLI reuses the sign-in from step 2. Confirm that the subscription is the one where you created the project.

```powershell
az account show --query name -o tsv
$env:MARKET_STORAGE_ACCOUNT = az storage account list -g rg-market-streaming --query "[?tags.project=='stock-market-streaming-pipeline'].name | [0]" -o tsv
$env:MARKET_STORAGE_ACCOUNT
npm.cmd start
```

The third line should print the storage account name. If it is blank, check your subscription and confirm that `rg-market-streaming` exists. When the terminal prints `Open http://127.0.0.1:4173`, open that address in your browser. Keep the dashboard terminal running. For later launches from a new PowerShell window, repeat this **Start the dashboard** block.

### Read the page during a run

| View | What to expect |
| --- | --- |
| Silver trades | Up to 100 recent validated, deduplicated trades matching the displayed run. |
| Gold rolling ten-trade windows | Up to 100 committed windows whose final trade belongs to the displayed run. Gold needs ten valid trades for the symbol and normally refreshes at three-minute input boundaries. |
| OHLC, trade count and VWAP | One candle, count and volume-weighted average price per UTC trade minute, calculated from all matching Silver trades. During replay, the horizontal axis shows the original market time. |

The page selects the run on the most recent tagged Bronze message. Until a new run publishes its first trade, the previous run can remain visible. To follow one specific run, press **Ctrl+C** in the dashboard terminal, set `$env:MARKET_RUN_ID` to the run ID from the pipeline’s printed CSV destination, and run `npm.cmd start` again. To return to automatic selection, stop the dashboard, run `Remove-Item Env:MARKET_RUN_ID`, and restart it.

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
