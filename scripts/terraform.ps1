function Get-ManagedLabRegion {
    $state = Join-Path $infra 'terraform.tfstate'
    $region = $null
    if (Test-Path $state) {
        $resources = (Get-Content -Raw $state | ConvertFrom-Json).resources
        foreach ($r in $resources) {
            foreach ($instance in $r.instances) {
                $rid = $instance.attributes.id
                if ($rid -match '^/subscriptions/([^/]+)' -and $Matches[1] -ne $active) { throw 'State belongs to another subscription.' }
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
        if ((Invoke-Tool az @('group','exists','-n',$rg,'-o','tsv')) -eq 'true') { throw 'Restore your original infra/terraform.tfstate before proceeding. A lab group already exists.' }
    }
}

function Assert-LabProviders {
    foreach ($provider in @('Compute','Network','Storage','ContainerService','ManagedIdentity')) {
        $p = "Microsoft.$provider"
        if ((Invoke-Tool az @('provider','show','-n',$p,'--query','registrationState','-o','tsv')) -ne 'Registered') { throw "Register $p in this subscription first." }
    }
}

function Invoke-LabTerraform([string]$action) {
    $tfDir = "-chdir=$infra"
    Invoke-Tool terraform @($tfDir,'init','-input=false')
    if ((Invoke-Tool terraform @($tfDir,'workspace','show')) -ne 'default') { throw 'Select the default Terraform workspace.' }
    Invoke-Tool terraform @($tfDir,'validate')
    $location = Get-ManagedLabRegion
    if (!$location) {
        Assert-NoExistingGroups
        if ($action -eq 'destroy') {
            Write-Host 'No managed lab group in state. Checking for remaining Terraform resources.'
            $location = 'chilecentral' # Required input for destroy of legacy or empty state.
        } elseif ($action -eq 'storage') {
            $location = Select-StorageRegion
        } else {
            Assert-LabProviders
            $location = Select-LabRegion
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
