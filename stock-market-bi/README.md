# Stock market localhost BI

This standalone React app reads the existing Azure Delta tables through a local Node.js process. It works alongside the pipeline and reads native event-time windows from the Gold workload. The browser receives only the recent trades and window metrics needed for the page. DuckDB runs in memory and uses the Delta transaction logs to select committed files.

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

The browser polls approximately every 60 seconds. DuckDB reads the latest 100 Silver trades and the latest 100 Gold windows directly from committed Delta tables. All five charts (OHLC, trade count, volume, mean price and VWAP) use the native Gold table `data/<SYMBOL>/gold_streaming`. No CSV or ten-trade mart is used. Windows are 60 seconds wide and advance every 15 seconds; they overlap, so counts/volume must not be summed across them. Partial windows and late trades can revise previous values. The reader retains the previous successful snapshot on a failed refresh.

If Gold is unavailable, run `python main.py deploy` and a live/historical session (or `python main.py maintenance gold`) from the root. Confirm Azure CLI authentication and blob data permissions. Check the Node terminal for the underlying DuckDB error. If port 4173 is already in use, stop the previous server.
