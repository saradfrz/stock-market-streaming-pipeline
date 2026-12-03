# NVDA streaming lab

Watch NVDA trades move through Kafka and Spark on Azure Kubernetes Service (AKS). The two streaming modes use the same Bronze, Silver and Gold tables and write one CSV for each three-minute interval.

| Mode | Input | Result |
| --- | --- | --- |
| `download-history` | Historical NVDA trades from the Alpaca IEX REST API | A gzip-compressed JSON Lines object in your Amazon S3 bucket for a specific 12-minute UTC interval. Run this once per interval, even with AKS offline. |
| `historical` | That S3 object | A producer publishes trades to Kafka at their recorded pace, including quiet periods. Works after market hours. |
| `live` | New NVDA trade messages on the Alpaca IEX WebSocket | A producer forwards incoming trades to Kafka for 12 minutes. Outside a trading session, the run may have no trades. |

**Where the files go.** S3 holds the replay input. Azure Storage holds Delta tables, Spark checkpoints, and CSV results. Use your existing repository and state-owning checkout for all three modes.

### Update an existing lab

Use the same checkout that owns the Terraform state. Apply the project files at the repository root, retain your local `.env`, `.venv`, and `infra/terraform.tfstate`, and finish any job already writing the shared checkpoints. From the project root in PowerShell, activate your virtual environment, verify the Azure subscription, then update the operator dependencies and workloads.

~~~powershell
.\.venv\Scripts\Activate.ps1
az account show --query name -o tsv
$env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
python -m pip install -r requirements.txt
python main.py ready
~~~

If readiness is true, run `python main.py deploy` and continue at step 4. For a new installation, start below.

## 1. Prepare your computer and accounts

You’ll need an Azure subscription where you can create a resource group, an AKS cluster, and a storage account. For live mode or history download, you’ll also need an Alpaca account with IEX data access. Historical playback only needs an existing capture in S3. The Azure lab provisions a virtual machine, disk, networking, and storage that can incur charges until you remove them in the cleanup step.

Install Python 3.11 or 3.12, Azure CLI, Terraform 1.9 or later in the 1.x series, and kubectl. Open a new Windows PowerShell terminal after installation. Check that each command prints a version.

~~~powershell
python --version
az version
terraform version
kubectl version --client
~~~

Get the project from this GitHub repository using **Code → Download ZIP** and extract it, or open your existing clone. In File Explorer, open the folder containing `main.py`, `requirements.txt`, and `infra`. Type `powershell` in the address bar and press Enter. Use this window as **Terminal A**.

~~~powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python main.py --help
~~~

The last command should list actions including `historical`, `live`, and `download-history`. If PowerShell blocks activation, use `.\.venv\Scripts\python.exe` in place of `python` for the remaining commands, including the dependency install.

## 2. Connect Azure and configure the data feed

In Terminal A, sign in and list the subscriptions available to your account.

~~~powershell
az login --use-device-code
az account list --query "[].{Name:name,ID:id}" --output table
~~~

Copy the ID of the subscription you want to use. Replace the placeholder below. Check the displayed name before continuing. Repeat the environment-variable assignment whenever you open a new terminal to run the lab launcher.

~~~powershell
az account set --subscription "YOUR-SUBSCRIPTION-ID"
$env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
az account show --query name -o tsv
~~~

Create the local credentials file and open it in Notepad.

~~~powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
~~~

Paste your Alpaca values after the equals signs for `ALPACA_API_KEY` and `ALPACA_API_SECRET`. Save and close the file. Keep it on your machine and out of Git. The launcher supplies these credentials to the producer.

## 3. Create the Azure lab

For an existing, ready lab, run `python main.py deploy` to install the updated workloads and continue to step 4. For a new lab, run these commands in Terminal A, one at a time. The plan previews the resources. During creation, review the Terraform prompt and type `yes` to proceed.

~~~powershell
python main.py plan
python main.py create
python main.py ready
~~~

Continue when `ready` prints **true**. At this point Kafka is running, the trade topic exists, and the processing code is installed. Keep this project folder, including `infra/terraform.tfstate`. Terraform uses that file to remove the resources later.

If setup reports an unregistered Azure provider, register the provider named in the error under **Subscriptions → your subscription → Resource providers**, then rerun the failed command. If Azure reports a quota or region restriction, see [deployment and regional requirements](deploy.md).

## 4. Choose your input

**For historical mode**, use an existing private Amazon S3 bucket. Configure the AWS CLI or SDK on your machine with a profile that has object write and read access to the chosen prefix. For example, with a configured AWS CLI profile, replace the values below and run in Terminal A. Select the actual region of your bucket.

~~~powershell
$env:AWS_PROFILE = "your-profile"
$env:AWS_DEFAULT_REGION = "your-bucket-region"
$s3 = "s3://your-bucket/nvda-history"
$start = "2026-12-02T15:00:00Z"
python main.py download-history --s3 $s3 --start $start
~~~

Wait for `Stored ... trades in s3://...`. Each line of the compressed object contains a JSON object with a symbol and trade. The example captures 15:00 through 15:12 UTC, excluding the endpoint. Choose a fully elapsed trading interval that your account can access. Use the same prefix and start for playback. AKS reads the object using a temporary signed GET URL. Keep the bucket private. The producer needs outbound access to S3.

**For live mode**, complete the Alpaca credentials in step 2 and choose an active US trading session. Live mode needs no AWS credentials or history capture. A feed disconnect or authentication failure fails the session visibly.

## 5. Open the Kafka terminal

In Terminal A, from the project root, run the following PowerShell commands. A separate console will display Kafka offsets, keys, and JSON records as they arrive. Leave it open.

~~~powershell
$python = (Resolve-Path .\.venv\Scripts\python.exe).Path
Start-Process -FilePath $python -ArgumentList 'main.py','watch','kafka' -WorkingDirectory $PWD.Path
~~~

Wait for the consumer to connect. A quiet topic leaves the console blank. Close any old scheduled writers before starting a session because Bronze and Silver share persistent checkpoints.

## 6. Start one 12-minute session

Choose **one** command in Terminal A.

~~~powershell
# Replay the capture from step 4
python main.py historical --s3 $s3 --start $start
~~~

~~~powershell
# Or receive new market trades
python main.py live
~~~

The launcher prints a unique run ID and CSV folder. It automatically retires a finished session on the next launch. If a session is active, wait for it to finish. Each run has four input intervals. The 12-minute clock starts after Spark is ready and the producer has opened its source. Provisioning, connection setup, Kafka acknowledgments, final Spark processing, and file upload can extend elapsed wall time.

## 7. Watch Bronze, Silver, Gold, and CSVs in separate terminals

Immediately after the launch command returns, paste this block in Terminal A. It opens four more consoles. They read messages from the beginning of the current Spark job log and follow new ones. Kafka continues running in its own console.

~~~powershell
foreach ($view in 'bronze','silver','gold','csv') {
    Start-Process -FilePath $python -ArgumentList 'main.py','watch',$view -WorkingDirectory $PWD.Path
}
~~~

| Terminal | What to look for |
| --- | --- |
| Kafka | A trade payload carrying the session run ID and interval number, alongside its topic offset. |
| Bronze | `[BRONZE]` with Spark batch ID, input rows and processing time after a micro-batch completes. Bronze retains the raw Kafka payload and offset. |
| Silver | `[SILVER]` with batch progress. Spark parses, validates and deduplicates trades. Input rows can include duplicates that produce no new Silver records. |
| Gold | `[GOLD]` when a three-minute input interval closes and its trades reach Silver. Spark refreshes the rolling ten-trade calculation, or reports that the current Silver version is already exported. |
| CSV | `[CSV]` after a successful upload, with the interval number, number of one-minute bars, and exact Azure blob path. |

Spark drains bounded snapshots of Kafka into Bronze, then Bronze into Silver, repeatedly throughout the session. It starts a fresh drain after the producer confirms Kafka delivery at each boundary. This lets the final export catch the end of the interval. Watchers are read-only. You can also run a watcher directly in an existing terminal, for example `python main.py watch gold`.

### Find the four files

Open **Azure portal → Resource groups → rg-nvda-streaming-lab → the storage account → Storage browser → Blob containers → exports → nvda → runs → your run ID**.

| Input closes at | File | Input covered |
| --- | --- | --- |
| 3 minutes | `interval-01.csv` | Minutes 0–3 |
| 6 minutes | `interval-02.csv` | Minutes 3–6 |
| 9 minutes | `interval-03.csv` | Minutes 6–9 |
| 12 minutes | `interval-04.csv` | Minutes 9–12 |

Each file is a separate extract for its interval. Download it as soon as its path appears. The columns are symbol, UTC minute, open, high, low, close, trade count, share volume, and volume-weighted average price (VWAP). Live trades belong to the interval when the producer receives them. Within each extract they are grouped by trade event minute. Historical trades retain their original timestamps. An empty interval produces a header-only file. Replaying the same trades produces a new run folder even if Silver already contains them.

The timestamps above are input boundaries. CSV visibility follows the Spark drain, Gold refresh, and Azure upload. A slow cluster can publish files later. In addition to these four files, the lab maintains its existing daily and Silver-version exports.

### Check a quiet or failed run

~~~powershell
az aks get-credentials -g rg-nvda-streaming-lab -n aks-nvda-lab --overwrite-existing
kubectl -n nvda-streaming get job nvda-session
kubectl -n nvda-streaming logs job/nvda-session -c producer --tail=30
kubectl -n nvda-streaming logs job/nvda-session -c spark --tail=50
~~~

For a missing S3 object, check the bucket, prefix and exact start timestamp in both commands. For a quiet live feed, check the producer for subscription errors and confirm you chose an active session. A failed job can leave some completed intervals in Azure. Inspect its logs before starting a new run. Check for four CSV paths and a completed Kubernetes job for a full run.

## 8. Clean up

Close the monitor windows and download any CSVs you want to keep. Wait for the active job to finish. From the checkout containing the original Terraform state, run:

~~~powershell
python main.py destroy
~~~

Review the plan before approving it. This removes the lab's Azure storage and cluster. Your separately managed S3 bucket retains the raw historical captures. See [deployment and cleanup](deploy.md) for Azure region, permission, and state-file details.
