function Get-ManagedProjectRegion {
    $state = Join-Path $infra 'terraform.tfstate'
    $region = $null
    if (Test-Path $state) {
        $resources = (Get-Content -Raw $state | ConvertFrom-Json).resources
        foreach ($r in $resources) {
            foreach ($instance in $r.instances) {
                $rid = $instance.attributes.id
                if ($rid -match '^/subscriptions/([^/]+)' -and $Matches[1] -ne $active) { throw 'State belongs to another subscription.' }
                if ($r.type -eq 'azurerm_resource_group' -and $rid -and $rid -ne "/subscriptions/$active/resourceGroups/$group") {
                    throw 'This state manages a different resource group. Use its original checkout for lifecycle operations.'
                }
                if ($r.type -eq 'azurerm_resource_group' -and $rid -eq "/subscriptions/$active/resourceGroups/$group") {
                    $region = $instance.attributes.location
                    if (!$region) { throw 'Terraform state lacks the location of the managed resource group.' }
                }
            }
        }
    }
    return $region
}

function Assert-NoExistingGroups {
    foreach ($rg in @($group,"$group-nodes")) {
        if ((Invoke-Tool az @('group','exists','-n',$rg,'-o','tsv')) -eq 'true') { throw 'Restore your original infra/terraform.tfstate before proceeding. A project group already exists.' }
    }
}

function Assert-ProjectProviders {
    foreach ($provider in @('Compute','Network','Storage','ContainerService','ManagedIdentity')) {
        $p = "Microsoft.$provider"
        if ((Invoke-Tool az @('provider','show','-n',$p,'--query','registrationState','-o','tsv')) -ne 'Registered') { throw "Register $p in this subscription first." }
    }
}

function Invoke-ProjectTerraform([string]$action) {
    $tfDir = "-chdir=$infra"
    Invoke-Tool terraform @($tfDir,'init','-input=false')
    if ((Invoke-Tool terraform @($tfDir,'workspace','show')) -ne 'default') { throw 'Select the default Terraform workspace.' }
    Invoke-Tool terraform @($tfDir,'validate')
    $location = Get-ManagedProjectRegion
    if (!$location) {
        Assert-NoExistingGroups
        if ($action -eq 'destroy') {
            Write-Host 'No managed project group in state. Checking for remaining Terraform resources.'
            $location = 'chilecentral' # Required input for destroy of legacy or empty state.
        } elseif ($action -eq 'storage') {
            $location = Select-StorageRegion
        } else {
            Assert-ProjectProviders
            $location = Select-ProjectRegion
        }
    }
    Write-Host "Terraform $action region: $location"
    $arguments = @($tfDir, $action, "-var=location=$location", '-lock-timeout=60s')
    if ($action -eq 'storage') {
        $arguments[1] = 'apply'
        $arguments += '-target=azurerm_storage_container.filesystem'
    }
    Invoke-Tool terraform $arguments
}
