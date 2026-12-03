param([ValidateSet('apply','destroy','plan','storage')][string]$Action)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot
$infra = Join-Path $root 'infra'
$group = 'rg-nvda-streaming-lab'
. (Join-Path $PSScriptRoot 'azure.ps1')
. (Join-Path $PSScriptRoot 'regions.ps1')
. (Join-Path $PSScriptRoot 'terraform.ps1')
$active = Get-LabSubscription
Invoke-LabTerraform $Action
