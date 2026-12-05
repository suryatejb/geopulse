param(
    [ValidateRange(4.0, 256.0)]
    [double]$MinimumFreeGiB = 4.0,
    [ValidateRange(1, 3600)]
    [int]$StartupTimeoutSeconds = 600,
    [switch]$StartArchiver
)

$ErrorActionPreference = 'Stop'

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$kubeconfig = Join-Path $repoRoot '.geopulse\kubeconfig'
$image = 'geopulse-phase7-spark:0.1.0'
$namespace = 'geopulse'

if (-not (Test-Path -LiteralPath $kubeconfig)) {
    throw 'The GeoPulse kubeconfig is missing. Create the Phase 0 kind cluster first.'
}
$env:KUBECONFIG = $kubeconfig

foreach ($tool in @('docker', 'kind', 'kubectl', 'helm')) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        throw "$tool was not found on PATH."
    }
}

$freeMemoryGiB = (Get-CimInstance -ClassName Win32_OperatingSystem).FreePhysicalMemory / 1MB
if ($freeMemoryGiB -lt $MinimumFreeGiB) {
    throw ("Only {0:N2} GiB of host memory is free; need at least {1:N2} GiB " +
        'before starting Phase 7 services.') -f $freeMemoryGiB, $MinimumFreeGiB
}

docker info --format '{{.OSType}}' | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'Docker is not responding. Start Docker Desktop before continuing.'
}
kubectl cluster-info | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'The GeoPulse Kubernetes cluster is not reachable.'
}
if ($StartArchiver) {
    kubectl -n kafka wait kafka/geopulse --for=condition=Ready --timeout=120s | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw 'The GeoPulse Kafka cluster is not Ready.'
    }
    kubectl -n kafka wait kafkatopic/pings --for=condition=Ready --timeout=120s | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw 'The Kafka pings topic is not Ready.'
    }
}

Push-Location $repoRoot
try {
    docker build --file Dockerfile.streaming --tag $image .
    if ($LASTEXITCODE -ne 0) {
        throw 'The Phase 7 Spark image build failed.'
    }
} finally {
    Pop-Location
}

kind load docker-image $image --name geopulse
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to load the Phase 7 image into the kind cluster.'
}

$existingSecret = & kubectl -n $namespace get secret geopulse-minio-credentials `
    --ignore-not-found -o name
if ($LASTEXITCODE -ne 0) {
    throw 'Could not check the MinIO credentials Secret.'
}
if (-not $existingSecret) {
    $bytes = New-Object byte[] 24
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    $password = [Convert]::ToBase64String($bytes)
    $secret = @{
        apiVersion = 'v1'
        kind = 'Secret'
        metadata = @{ name = 'geopulse-minio-credentials'; namespace = $namespace }
        type = 'Opaque'
        data = @{
            'root-user' = [Convert]::ToBase64String(
                [Text.Encoding]::UTF8.GetBytes('geopulse')
            )
            'root-password' = [Convert]::ToBase64String(
                [Text.Encoding]::UTF8.GetBytes($password)
            )
        }
    } | ConvertTo-Json -Depth 5 -Compress
    $secret | kubectl apply -f -
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to create MinIO credentials.'
    }
    Remove-Variable bytes, password, secret
}

kubectl apply -f (Join-Path $PSScriptRoot 'checkpoint-pvc.yaml')
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to create the Phase 7 checkpoint PVC.'
}
kubectl apply -f (Join-Path $PSScriptRoot 'minio.yaml')
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to apply the MinIO manifest.'
}
kubectl -n $namespace rollout status statefulset/geopulse-minio --timeout=180s
if ($LASTEXITCODE -ne 0) {
    throw 'MinIO did not become Ready.'
}

kubectl -n $namespace delete job geopulse-minio-create-bucket --ignore-not-found | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to remove the previous bucket initialization Job.'
}
kubectl apply -f (Join-Path $PSScriptRoot 'bucket-job.yaml')
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to create the MinIO bucket initialization Job.'
}
kubectl -n $namespace wait job/geopulse-minio-create-bucket `
    --for=condition=Complete --timeout=180s
if ($LASTEXITCODE -ne 0) {
    kubectl -n $namespace describe job geopulse-minio-create-bucket
    throw 'The MinIO bucket initialization Job did not complete.'
}

$helmRoot = Join-Path (Resolve-Path (Join-Path $repoRoot '.geopulse')).Path 'helm'
$env:HELM_REPOSITORY_CONFIG = Join-Path $helmRoot 'repositories.yaml'
$env:HELM_REPOSITORY_CACHE = Join-Path $helmRoot 'repository-cache'
New-Item -ItemType Directory -Force $env:HELM_REPOSITORY_CACHE | Out-Null
helm repo add spark-operator https://kubeflow.github.io/spark-operator --force-update
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to configure the Spark Operator Helm repository.'
}
helm repo update spark-operator
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to update the Spark Operator Helm repository.'
}
$operatorValues = Join-Path $PSScriptRoot 'spark-operator-values.yaml'
helm upgrade --install geopulse-spark-operator spark-operator/spark-operator `
    --namespace spark-operator `
    --create-namespace `
    --version 2.6.0 `
    --values $operatorValues `
    --wait `
    --timeout 5m
if ($LASTEXITCODE -ne 0) {
    throw 'The Spark Operator did not become ready.'
}

if (-not $StartArchiver) {
    Write-Output 'Phase 7 infrastructure is ready. Run a bounded backfill before starting the archiver.'
    kubectl -n $namespace get statefulset,pods,pvc
    exit 0
}

$backfillState = & kubectl -n $namespace get sparkapplication geopulse-bounded-backfill `
    --ignore-not-found -o 'jsonpath={.status.applicationState.state}'
if ($LASTEXITCODE -ne 0) {
    throw 'Could not check the Phase 7 backfill state.'
}
if ($backfillState -eq 'RUNNING' -or $backfillState -eq 'SUBMITTED' -or
    $backfillState -eq 'FAILING' -or $backfillState -eq 'SUBMISSION_PENDING') {
    throw 'The backfill must finish before starting the archiver on the same Iceberg table.'
}

kubectl apply -f (Join-Path $PSScriptRoot 'spark-archiver.yaml')
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to apply the Phase 7 Spark archiver.'
}

$deadline = [DateTime]::UtcNow.AddSeconds($StartupTimeoutSeconds)
while ([DateTime]::UtcNow -lt $deadline) {
    $state = & kubectl -n $namespace get sparkapplication geopulse-raw-ping-archiver `
        -o 'jsonpath={.status.applicationState.state}'
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the Spark archiver status.'
    }
    if ($state -eq 'RUNNING') {
        Write-Output 'The Phase 7 raw-ping archiver is running.'
        kubectl -n $namespace get sparkapplication,pods,pvc
        exit 0
    }
    if ($state -eq 'FAILED' -or $state -eq 'FAILING' -or $state -eq 'SUBMISSION_FAILED') {
        kubectl -n $namespace describe sparkapplication geopulse-raw-ping-archiver
        throw "The Spark archiver entered state '$state'."
    }
    Start-Sleep -Seconds 5
}

kubectl -n $namespace describe sparkapplication geopulse-raw-ping-archiver
throw "The Spark archiver did not reach RUNNING within $StartupTimeoutSeconds seconds."
