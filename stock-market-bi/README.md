# Stock market localhost BI

## 5. Watch the session in the local BI dashboard

Keep the pipeline running in the first PowerShell window. In a **second window**, start the React dashboard. It reads only the committed `gold_streaming` Delta table directly from Azure, refreshing every 60 seconds. OHLC, volume, VWAP, the latest window VWAP and the Gold records table use this single source. No separate transaction-log listing is performed; DuckDB resolves Delta metadata internally. You can also open it after a session finishes, while the storage account still exists.

### First-time setup

Install Node.js 22.12 or later with npm. Open PowerShell at the repository root (the folder containing `config.json`) or in `stock-market-bi`. The commands below detect either starting directory and move to the dashboard folder, where its `package.json` is located. Keep `stock-market-bi` inside the project so it can read `../config.json`.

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

### Troubleshoot an empty dashboard

Open http://127.0.0.1:4173/api/snapshot in your browser while the dashboard server is running. HTTP 202 indicates the initial read is still running; after a read finishes, the endpoint returns the latest completed snapshot (including a Gold warning, if any). The dashboard retains previous successful rows if Gold temporarily fails.

From PowerShell in `stock-market-bi`, verify the Gold transaction log path:

```powershell
$symbol = (Get-Content ..\config.json -Raw | ConvertFrom-Json).symbol
az storage blob list --account-name $env:MARKET_STORAGE_ACCOUNT --container-name data --auth-mode login --prefix "$symbol/gold_streaming/_delta_log/" --query "[].name" -o tsv
```

Gold needs a committed Delta transaction log. If it is missing, inspect the Spark session and confirm the configured symbol and output path. Do not delete storage or checkpoints to fix the BI. The dashboard refreshes every 60 seconds and retains the last successful Gold snapshot during a query. Remote reads do not overlap. The browser checks the local API every three seconds only while a read is running, without starting another Azure query; otherwise it schedules the next refresh for 60 seconds after the previous cycle began. The dashboard shows the last successful read time in local time. Each read retrieves the latest 100 Gold windows; this is snapshot polling, not an incremental reader. Data becomes visible only after Spark commits it and DuckDB finishes reading it. A slow query may take longer than 60 seconds.

Run `node --test` to check the local refresh and reader logic with mocked storage.
