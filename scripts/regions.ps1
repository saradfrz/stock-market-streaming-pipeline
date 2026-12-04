function Get-LocationPolicies {
    $azProgram = 'az'
    $prefix = @()
    if ($env:OS -eq 'Windows_NT') {
        $azBin = Split-Path (Get-Command az.cmd).Source
        $azProgram = Join-Path $azBin '..\python.exe'
        $prefix = @('-IBm', 'azure.cli')
    }
    $json = Invoke-Tool $azProgram ($prefix + @('policy', 'assignment', 'list', '--disable-scope-strict-match', 'true', '--filter', 'atScope()', '-o', 'json'))
    $assignments = ($json -join "`n") | ConvertFrom-Json
    foreach ($assignment in $assignments) {
        if ($assignment.enforcementMode -eq 'DoNotEnforce') { continue }
        $definition = ($assignment.policyDefinitionId -split '/')[-1]
        $builtIns = @('e56962a6-4747-49cd-b67b-bf8b01975c4c', 'e765b5de-1225-4ba3-bd56-1ac6695af988', 'b86dabb9-b578-4d7b-b842-3b45e95769a1')
        if ($assignment.name -ne 'sys.regionrestriction' -and $definition -notin $builtIns) { continue }
        $allowed = $assignment.parameters.listOfAllowedLocations.value
        if ($null -eq $allowed) { $allowed = $assignment.parameters.allowedLocations.value }
        if ($null -eq $allowed) { throw "Could not read allowed locations from policy $($assignment.name)." }
        [pscustomobject]@{ Name = $assignment.name; Locations = @($allowed); Exclusions = @($assignment.notScopes) }
    }
}

function Get-PolicyRegionIssue($location, $policies, $groups) {
    foreach ($policy in $policies) {
        if ($location -in $policy.Locations) { continue }
        # A resource-group-only policy also applies when creating the AKS node group.
        foreach ($name in $groups) {
            $id = "/subscriptions/$active/resourceGroups/$name"
            if ($id -notin $policy.Exclusions -and "/subscriptions/$active" -notin $policy.Exclusions) {
                return "excluded by policy $($policy.Name)"
            }
        }
    }
}

function Get-RegionIssue($location, $size, $policies, $aksLocations) {
    $policyIssue = Get-PolicyRegionIssue $location $policies @($group, "$group-nodes")
    if ($policyIssue) { return $policyIssue }
    if ($location -notin $aksLocations) { return 'AKS is unavailable in this region' }

    $json = Invoke-Tool az @('vm','list-skus','--location',$location,'--resource-type','virtualMachines','--size',$size,'--all','-o','json')
    $skus = ($json -join "`n") | ConvertFrom-Json
    $sku = $skus | Where-Object name -eq $size | Select-Object -First 1
    if (!$sku) { return "$size is unavailable" }
    foreach ($restriction in $sku.restrictions) {
        if ($restriction.type -eq 'Location' -and (!$restriction.values -or $location -in $restriction.values)) {
            return "$size is restricted for this subscription"
        }
    }
    $cores = [int](($sku.capabilities | Where-Object name -eq 'vCPUs').value)
    if ($cores -le 0) { throw "Could not determine the vCPU count for $size in $location." }
    $json = Invoke-Tool az @('vm','list-usage','--location',$location,'-o','json')
    $usage = ($json -join "`n") | ConvertFrom-Json
    foreach ($quota in @('cores', $sku.family)) {
        $row = $usage | Where-Object { $_.name.value -eq $quota } | Select-Object -First 1
        if (!$row) { return "no quota entry for $quota" }
        $free = $row.limit - $row.currentValue
        if ($free -lt $cores) { return "$quota quota has $free free vCPUs, needs $cores" }
    }
}

function Select-ProjectRegion {
    $size = (Get-Content -Raw (Join-Path $infra 'platform.auto.tfvars.json') | ConvertFrom-Json).node_vm_size
    $policies = @(Get-LocationPolicies)
    $json = Invoke-Tool az @('provider','show','-n','Microsoft.ContainerService','-o','json')
    $provider = ($json -join "`n") | ConvertFrom-Json
    $aks = $provider.resourceTypes | Where-Object resourceType -eq 'managedClusters'
    if (!$aks.locations) { throw 'Could not read AKS regional availability.' }
    $aksLocations = @($aks.locations | ForEach-Object { ($_ -replace ' ', '').ToLowerInvariant() })
    foreach ($location in (@('eastus','westus','chilecentral') + $aksLocations | Select-Object -Unique)) {
        $issue = Get-RegionIssue $location $size $policies $aksLocations
        if (!$issue) { return $location }
        Write-Host "Skipping ${location}: $issue."
    }
    throw "No eligible region for $size. See the reason printed for each region."
}

function Select-StorageRegion {
    $policies = @(Get-LocationPolicies)
    $json = Invoke-Tool az @('provider', 'show', '-n', 'Microsoft.Storage', '-o', 'json')
    $provider = ($json -join "`n") | ConvertFrom-Json
    if ($provider.registrationState -ne 'Registered') { throw 'Register Microsoft.Storage first.' }
    $accounts = $provider.resourceTypes | Where-Object resourceType -eq 'storageAccounts'
    $locations = @($accounts.locations | ForEach-Object { ($_ -replace ' ', '').ToLowerInvariant() })
    foreach ($location in @('eastus','westus','chilecentral')) {
        if ($location -in $locations -and !(Get-PolicyRegionIssue $location $policies @($group))) { return $location }
    }
    throw 'No policy-allowed storage region among eastus, westus and chilecentral.'
}
