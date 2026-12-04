# NVDA streaming on Azure

Run a 12-minute NVDA trading session on Azure Kubernetes Service (AKS). A Python producer sends Alpaca IEX trades to Kafka. Spark reads Kafka, builds Bronze, Silver and Gold Delta tables, and exports one CSV per three-minute interval.

| Mode | PowerShell command | What happens |
| --- | --- | --- |
| Manage the platform | `python main.py create` or `python main.py destroy` | Provision or remove the Azure lab. |
| Run live | `python main.py live` | Subscribe to new NVDA trades over the Alpaca WebSocket for 12 minutes. |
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

Interactive Windows runs automatically open a broker-log window and a producer-log window. Streaming runs also open windows for Kafka records, the full Spark log, Bronze, Silver, Gold and CSV output. These last four views filter logs from the same Spark container. On Linux or in redirected output, the launcher streams the active containers into the current terminal with labels. Leave the launcher running through job completion. For diagnostics after the windows close, see [monitoring and reruns](docs/orchestration.md).

## 5. Find your data and clean up

In Azure portal, open **Resource groups → rg-nvda-streaming-lab → the storage account → Storage browser → Blob containers**.

| Container and path | Contents |
| --- | --- |
| `exports/history/windows/` | One compressed capture per requested window. The filename records its UTC start. |
| `data/bronze`, `data/silver`, `data/gold` | Kafka records, validated and deduplicated trades, and rolling ten-trade results. |
| `exports/nvda/runs/<run-id>/` | Four files named `interval-01.csv` through `interval-04.csv`. Each contains one-minute price bars for its interval. |

The launcher prints the run ID. The input intervals close after 3, 6, 9 and 12 minutes. Files appear after Spark finishes processing each interval and uploads it. A header-only CSV means that interval had no qualifying trades.

Download any captures or results you want to keep. From the checkout containing the original Terraform state, run:

```powershell
python main.py destroy
```

This removes the lab storage, cluster and node resources after you approve the Terraform plan. The subsequent `NetworkWatcherRG` cleanup runs without a second prompt and prints the reason if shared monitoring resources remain.
