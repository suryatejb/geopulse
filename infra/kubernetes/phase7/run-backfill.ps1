param(
    [ValidateRange(4.0, 256.0)]
    [double]$MinimumFreeGiB = 4.0,
    [ValidateRange(1, 1800)]
    [int]$StartupTimeoutSeconds = 1200
)

$ErrorActionPreference = 'Stop'

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$kubeconfig = Join-Path $repoRoot '.geopulse\kubeconfig'
$namespace = 'geopulse'

if (-not (Test-Path -LiteralPath $kubeconfig)) {
    throw 'The GeoPulse kubeconfig is missing. Create the Phase 0 kind cluster first.'
}
$env:KUBECONFIG = $kubeconfig

foreach ($tool in @('kubectl')) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        throw "$tool was not found on PATH."
    }
}

$freeMemoryGiB = (Get-CimInstance -ClassName Win32_OperatingSystem).FreePhysicalMemory / 1MB
if ($freeMemoryGiB -lt $MinimumFreeGiB) {
    throw ("Only {0:N2} GiB of host memory is free; need at least {1:N2} GiB " +
        'before running the Phase 7 backfill.') -f $freeMemoryGiB, $MinimumFreeGiB
}

kubectl cluster-info | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'The GeoPulse Kubernetes cluster is not reachable.'
}
kubectl -n $namespace rollout status statefulset/geopulse-minio --timeout=180s
if ($LASTEXITCODE -ne 0) {
    throw 'MinIO must be Ready before running the backfill.'
}
kubectl -n $namespace get secret geopulse-minio-credentials -o name | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'MinIO credentials are missing; deploy Phase 7 infrastructure first.'
}
kubectl get crd sparkapplications.sparkoperator.k8s.io -o name | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'The Spark Operator CRD is missing; deploy Phase 7 infrastructure first.'
}

$archiver = & kubectl -n $namespace get sparkapplication geopulse-raw-ping-archiver `
    --ignore-not-found -o name
if ($LASTEXITCODE -ne 0) {
    throw 'Could not check the Spark archiver state.'
}
if ($archiver) {
    $archiverState = & kubectl -n $namespace get sparkapplication geopulse-raw-ping-archiver `
        -o 'jsonpath={.status.applicationState.state}'
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the Spark archiver state.'
    }
    if ($archiverState -ne 'COMPLETED' -and $archiverState -ne 'FAILED' -and
        $archiverState -ne 'SUBMISSION_FAILED') {
        throw "The archiver is not in a terminal state ('$archiverState'); backfill is unsafe."
    }
}

$previous = & kubectl -n $namespace get sparkapplication geopulse-bounded-backfill `
    --ignore-not-found -o name
if ($LASTEXITCODE -ne 0) {
    throw 'Could not check for a previous backfill application.'
}
if ($previous) {
    $previousState = & kubectl -n $namespace get sparkapplication geopulse-bounded-backfill `
        -o 'jsonpath={.status.applicationState.state}'
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the previous backfill state.'
    }
    if ($previousState -ne 'COMPLETED' -and $previousState -ne 'FAILED' -and
        $previousState -ne 'SUBMISSION_FAILED') {
        throw "The previous backfill is not in a terminal state ('$previousState')."
    }
    kubectl -n $namespace delete sparkapplication geopulse-bounded-backfill --wait=true
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to remove the previous completed backfill application.'
    }
}

kubectl apply -f (Join-Path $PSScriptRoot 'spark-backfill.yaml')
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to apply the Phase 7 backfill.'
}

$deadline = [DateTime]::UtcNow.AddSeconds($StartupTimeoutSeconds)
while ([DateTime]::UtcNow -lt $deadline) {
    $state = & kubectl -n $namespace get sparkapplication geopulse-bounded-backfill `
        -o 'jsonpath={.status.applicationState.state}'
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the Spark backfill status.'
    }
    if ($state -eq 'COMPLETED') {
        Write-Output 'The bounded Phase 7 backfill completed.'
        kubectl -n $namespace get sparkapplication,pods
        exit 0
    }
    if ($state -eq 'FAILED' -or $state -eq 'FAILING' -or $state -eq 'SUBMISSION_FAILED') {
        kubectl -n $namespace describe sparkapplication geopulse-bounded-backfill
        throw "The backfill entered state '$state'."
    }
    Start-Sleep -Seconds 5
}

kubectl -n $namespace describe sparkapplication geopulse-bounded-backfill
throw "The backfill did not complete within $StartupTimeoutSeconds seconds."
