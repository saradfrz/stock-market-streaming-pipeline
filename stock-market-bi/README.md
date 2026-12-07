# Stock market localhost BI

## 5. Watch the session in the local BI dashboard

Keep the continuous live pipeline running in the first PowerShell window. In a **second window**, start the React dashboard. It reads the committed Delta tables directly from Azure and checks for updates every second, displaying new Gold data when a commit is available. You can also open it after a session finishes, while the storage account still exists.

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
