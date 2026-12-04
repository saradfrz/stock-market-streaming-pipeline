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
- **Gold is empty** — check for a Gold commit after a three-minute boundary. A complete window requires ten distinct Silver trades for the symbol.
- **Slow polling** — the reader loads the symbol’s committed Silver and Gold data over the network. The browser skips a tick while its previous read is pending. Previous data remains visible on a refresh failure.
- **Port 4173 in use** — stop the previous instance before starting another.

The sliding window explores the newest 100 committed Gold windows for the configured symbol. Play advances to the next available window every 750 ms. The shaded band covers its ten Silver trades and the dashed line shows its stored Gold VWAP. Previous, Next and the slider inspect a fixed snapshot. Follow latest resumes tracking new commits.
