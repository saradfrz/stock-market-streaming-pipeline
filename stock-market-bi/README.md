# Stock market localhost BI

This standalone React app reads the existing Azure Delta tables through a local Node.js process. It works alongside the pipeline and requires no workload deployment. The browser receives only the rows and minute bars needed for the page. DuckDB runs in memory and uses the Delta transaction logs to select committed files.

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

The browser requests a snapshot immediately and every 60 seconds. The local reader coalesces simultaneous requests and caches a successful response for 55 seconds. It finds the run ID on the newest tagged Bronze message, then matches that run's distinct trade keys to committed Silver and Gold rows. Each grid shows the newest 100 matching records by event time. Charts aggregate **all matched Silver trades** by their original UTC minute. OHLC uses trade order within the minute, trade count counts deduplicated trades, and VWAP weights price by shares. Minutes without trades have no candle. Each chart has a fixed-height viewport and equally spaced observations. New minutes appear progressively after each successful refresh. Scroll left to inspect history or move back to the right edge to follow new points. Hover, tap or keyboard-focus an observation to see its values.
 
The two rolling charts use the last ten deduplicated Silver trades in the displayed run, sampled at the final trade of each observed UTC minute. The arithmetic mean gives every trade equal weight. The weighted mean divides total traded value by shares across those same ten trades. Both display the first and last event timestamps of the selected window. A window can span multiple minutes. Gold's separate table can include pre-run trades. The clock displays UTC hours, minutes, seconds and hundredths.

A replay of an older market day keeps its original event times. Existing Silver or Gold records may appear as soon as their keys arrive again in Bronze. The latest active minute can change on the next refresh. Gold's ten-trade windows use the full Silver history, and the pipeline normally refreshes Gold at three-minute boundaries. The two tables commit independently. A browser refresh cannot advance either table's commit time.

Before a new run publishes its first message, the automatic view keeps showing the last run with data. An entirely quiet run has no tagged Bronze messages. To follow a particular run, including an empty one, set its ID from the launcher's CSV destination before starting the app:

```powershell
$env:MARKET_RUN_ID = "PASTE-THE-RUN-ID-HERE"
npm start
```

Clear the override with `Remove-Item Env:MARKET_RUN_ID` and restart to follow the newest published run again.

## Diagnostics

- **403 when querying storage** — check the signed-in Azure user, the selected account and blob data permissions. Check storage firewall or private-network access if the role is already assigned.
- **Delta table unavailable** — run a live or historical session at least once. Capture-only mode writes an archive and never creates Bronze/Silver/Gold tables. The Node terminal logs the underlying query error.
- **Gold is empty** — check for a Gold commit after a three-minute boundary. A complete window requires ten distinct Silver trades for the symbol. The dashboard matches the window's final trade to the displayed run.
- **Slow polling** — this project reader scans Bronze for membership and queries Delta over the network. The browser skips a tick while its previous read is pending. Previous data remains visible on a refresh failure.
- **Port 4173 in use** — stop the previous instance before starting another.

The Sliding trade window explores the latest 100 Silver records for this run. Play advances one trade every 750 ms. Previous, Next and the slider inspect a fixed snapshot. Follow latest resumes tracking new snapshots. The band contains exactly ten trades, and the dashed line is their share-weighted mean. Horizontal spacing represents trade order. The UTC labels show event times.
