param(
    [double]$MinimumFreeGiB = 3,
    [switch]$AllowUntestedKubernetesVersion
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$kubeconfig = Join-Path $repoRoot '.geopulse\kubeconfig'
$terraformDirectory = Join-Path $repoRoot 'infra\terraform\phase5'

if (-not (Test-Path -LiteralPath $kubeconfig)) {
    throw 'The GeoPulse kubeconfig is missing.'
}
$terraformCommand = Get-Command terraform -ErrorAction SilentlyContinue
if (-not $terraformCommand) {
    throw 'Terraform 1.10 or later was not found on PATH.'
}
$kubectlCommand = Get-Command kubectl -ErrorAction SilentlyContinue
if (-not $kubectlCommand) {
    throw 'kubectl was not found on PATH.'
}
$helmCommand = Get-Command helm -ErrorAction SilentlyContinue
if (-not $helmCommand) {
    throw 'Helm 3 or later was not found on PATH.'
}
$terraform = $terraformCommand.Source
$kubectl = $kubectlCommand.Source
$helm = $helmCommand.Source
$env:KUBECONFIG = $kubeconfig

$kedaRepository = 'https://kedacore.github.io/charts'
& $helm repo add keda $kedaRepository --force-update
if ($LASTEXITCODE -ne 0) {
    throw 'Could not add the official KEDA Helm repository.'
}
& $helm repo update
if ($LASTEXITCODE -ne 0) {
    throw 'Could not refresh the Helm repository indexes.'
}

$context = & $kubectl config current-context
if ($LASTEXITCODE -ne 0 -or $context -ne 'kind-geopulse') {
    throw 'The current context is not the expected kind-geopulse cluster.'
}

& $kubectl wait --for=condition=Ready nodes --all --timeout=90s
if ($LASTEXITCODE -ne 0) {
    throw 'The GeoPulse Kubernetes nodes are not all ready.'
}
$readyNodes = & $kubectl get nodes --no-headers
if ($LASTEXITCODE -ne 0 -or @($readyNodes).Count -ne 3) {
    throw 'Expected exactly three reachable kind nodes.'
}

$versionJson = & $kubectl version --output=json
if ($LASTEXITCODE -ne 0) {
    throw 'The GeoPulse Kubernetes API is not reachable.'
}
$serverVersion = ($versionJson | ConvertFrom-Json).serverVersion
$serverMinor = [int]($serverVersion.minor -replace '\D', '')
if ($serverMinor -lt 34 -or $serverMinor -gt 36) {
    if ($serverMinor -ne 37 -or -not $AllowUntestedKubernetesVersion) {
        $versionMessage = ("KEDA 2.21.1 is tested with Kubernetes 1.34 through 1.36; " +
            "the cluster reports version {0}.{1}.") -f $serverVersion.major, $serverVersion.minor
        throw $versionMessage
    }
    Write-Warning 'Proceeding with KEDA 2.21.1 on Kubernetes 1.37, which is outside its tested range.'
}

$apiJson = & $kubectl -n geopulse get deployment geopulse-api -o json
if ($LASTEXITCODE -ne 0) {
    throw 'Could not inspect the GeoPulse API deployment.'
}
$apiDeployment = $apiJson | ConvertFrom-Json
$apiContainer = $apiDeployment.spec.template.spec.containers |
    Where-Object { $_.name -eq 'api' }
$apiSecret = ($apiContainer.env |
    Where-Object { $_.name -eq 'DATABASE_URL' }).valueFrom.secretKeyRef.name
$apiMode = ($apiContainer.env |
    Where-Object { $_.name -eq 'PING_INGESTION_MODE' }).value
$apiTopic = $apiContainer.env | Where-Object { $_.name -eq 'KAFKA_TOPIC' }
$apiServers = ($apiContainer.env |
    Where-Object { $_.name -eq 'KAFKA_BOOTSTRAP_SERVERS' }).value
if ($apiSecret -ne 'geopulse-citus-database' -or $apiMode -ne 'kafka' -or
    ($apiTopic -and $apiTopic.value -ne 'pings') -or
    $apiServers -ne 'geopulse-kafka-bootstrap.kafka.svc:9092') {
    throw 'The API must publish the default pings topic to Kafka and use the Citus database.'
}

$writerJson = & $kubectl -n geopulse get deployment geopulse-kafka-writer -o json
if ($LASTEXITCODE -ne 0) {
    throw 'The Citus Kafka writer deployment was not found.'
}
$writer = $writerJson | ConvertFrom-Json
$writerContainer = $writer.spec.template.spec.containers |
    Where-Object { $_.name -eq 'kafka-writer' }
$writerSecret = ($writerContainer.env |
    Where-Object { $_.name -eq 'DATABASE_URL' }).valueFrom.secretKeyRef.name
$writerTopic = $writerContainer.env | Where-Object { $_.name -eq 'KAFKA_TOPIC' }
$writerGroup = $writerContainer.env | Where-Object { $_.name -eq 'KAFKA_GROUP_ID' }
$writerServers = ($writerContainer.env |
    Where-Object { $_.name -eq 'KAFKA_BOOTSTRAP_SERVERS' }).value
$writerReplicas = [int]$writer.spec.replicas
if ($writerSecret -ne 'geopulse-citus-database' -or
    $writerReplicas -lt 1 -or $writerReplicas -gt 6 -or
    ($writerTopic -and $writerTopic.value -ne 'pings') -or
    ($writerGroup -and $writerGroup.value -ne 'geopulse-ping-writer') -or
    $writerServers -ne 'geopulse-kafka-bootstrap.kafka.svc:9092' -or
    [int]$writer.status.readyReplicas -lt 1) {
    throw 'Expected one to six ready Citus writers using the default topic and consumer group.'
}

& $kubectl -n kafka wait kafka/geopulse --for=condition=Ready --timeout=120s
if ($LASTEXITCODE -ne 0) {
    throw 'Kafka is not ready.'
}
& $kubectl -n kafka wait kafkatopic/pings --for=condition=Ready --timeout=120s
if ($LASTEXITCODE -ne 0) {
    throw 'The Kafka pings topic is not ready.'
}
$topicJson = & $kubectl -n kafka get kafkatopic pings -o json
if ($LASTEXITCODE -ne 0) {
    throw 'Could not inspect the Kafka pings topic.'
}
if ([int](($topicJson | ConvertFrom-Json).spec.partitions) -ne 6) {
    throw 'The pings topic must have exactly six partitions for this scaling configuration.'
}

$freeMemoryGiB = (Get-CimInstance -ClassName Win32_OperatingSystem).FreePhysicalMemory / 1MB
if ($freeMemoryGiB -lt $MinimumFreeGiB) {
    $memoryMessage = ("Only {0:N2} GiB of host memory is free; need at least {1:N2} GiB " +
        'before installing KEDA and enabling writer autoscaling.') -f `
        $freeMemoryGiB, $MinimumFreeGiB
    throw $memoryMessage
}

& $terraform "-chdir=$terraformDirectory" init -input=false
if ($LASTEXITCODE -ne 0) {
    throw 'Terraform initialization failed.'
}

$freeMemoryGiB = (Get-CimInstance -ClassName Win32_OperatingSystem).FreePhysicalMemory / 1MB
if ($freeMemoryGiB -lt $MinimumFreeGiB) {
    $memoryMessage = ("Only {0:N2} GiB of host memory is free after Terraform initialization; need at least " +
        "{1:N2} GiB before applying Phase 5.") -f $freeMemoryGiB, $MinimumFreeGiB
    throw $memoryMessage
}

& $terraform "-chdir=$terraformDirectory" apply
if ($LASTEXITCODE -ne 0) {
    throw 'Terraform could not apply Phase 5. Inspect the plan and cluster before retrying.'
}

Write-Output 'KEDA is installed and the Citus Kafka writer is configured to scale on consumer-group lag.'
