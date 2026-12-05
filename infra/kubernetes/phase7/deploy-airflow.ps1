param(
    [ValidateRange(6.0, 256.0)]
    [double]$MinimumFreeGiB = 6.0,
    [ValidateRange(1, 3600)]
    [int]$StartupTimeoutSeconds = 600
)

$ErrorActionPreference = 'Stop'

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$kubeconfig = Join-Path $repoRoot '.geopulse\kubeconfig'
$image = 'geopulse-airflow:3.1.3-0.1.0'
$namespace = 'airflow'

if (-not (Test-Path -LiteralPath $kubeconfig)) {
    throw 'The GeoPulse kubeconfig is missing. Create the Phase 0 kind cluster first.'
}
$env:KUBECONFIG = $kubeconfig

foreach ($tool in @('docker', 'kind', 'kubectl')) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        throw "$tool was not found on PATH."
    }
}

$freeMemoryGiB = (Get-CimInstance -ClassName Win32_OperatingSystem).FreePhysicalMemory / 1MB
if ($freeMemoryGiB -lt $MinimumFreeGiB) {
    throw ("Only {0:N2} GiB of host memory is free; need at least {1:N2} GiB " +
        'before starting the Phase 7 Airflow scheduler.') -f $freeMemoryGiB, $MinimumFreeGiB
}

docker info --format '{{.OSType}}' | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'Docker is not responding. Start Docker Desktop before continuing.'
}
kubectl cluster-info | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'The GeoPulse Kubernetes cluster is not reachable.'
}
kubectl -n geopulse rollout status statefulset/geopulse-minio --timeout=180s
if ($LASTEXITCODE -ne 0) {
    throw 'MinIO must be Ready before installing Airflow.'
}
kubectl get crd sparkapplications.sparkoperator.k8s.io -o name | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'The Spark Operator CRD is missing; deploy Phase 7 infrastructure first.'
}
kubectl -n geopulse get secret geopulse-minio-credentials -o name | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'MinIO credentials are missing; deploy Phase 7 infrastructure first.'
}

Push-Location $repoRoot
try {
    docker build --file infra/airflow/Dockerfile --tag $image .
    if ($LASTEXITCODE -ne 0) {
        throw 'The GeoPulse Airflow image build failed.'
    }
} finally {
    Pop-Location
}

kind load docker-image $image --name geopulse
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to load the Airflow image into the kind cluster.'
}
kubectl apply -f (Join-Path $PSScriptRoot 'airflow.yaml')
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to apply the Airflow deployment.'
}
kubectl -n $namespace rollout status deployment/geopulse-airflow `
    --timeout="$($StartupTimeoutSeconds)s"
if ($LASTEXITCODE -ne 0) {
    kubectl -n $namespace describe deployment geopulse-airflow
    throw 'The Airflow deployment did not become Ready.'
}

Write-Output 'The Phase 7 Airflow scheduler is Ready.'
kubectl -n $namespace get deployment,pods,pvc,service
