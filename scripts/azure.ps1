function Invoke-Tool($program, [string[]]$arguments) {
    & $program @arguments
    if ($LASTEXITCODE -ne 0) { throw "$program $($arguments[0]) failed (exit $LASTEXITCODE)." }
}

function Get-ProjectSubscription {
    if (!$env:ARM_SUBSCRIPTION_ID) {
        throw 'Set ARM_SUBSCRIPTION_ID as described in README.md.'
    }
    $active = Invoke-Tool az @('account','show','--query','id','-o','tsv')
    if ($active -ne $env:ARM_SUBSCRIPTION_ID) { throw 'The active Azure CLI subscription differs from ARM_SUBSCRIPTION_ID.' }
    return $active
}

