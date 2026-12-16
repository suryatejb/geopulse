<#
Removes GeoPulse (autoscaling, monitoring objects, API, writer, the Spark job, Redis,
Kafka, Citus) from EKS before `terraform destroy`, and deletes this session's Spark
checkpoint from S3.

Why this exists: Terraform did not create the ALB or the database and Kafka volumes;
Kubernetes did. If the cluster is destroyed first, they are left behind, keep costing
money, and can block the VPC from being deleted. This script removes them in a safe
order and waits until AWS has actually deleted them. Terraform removes the operators
(Strimzi, KEDA, kube-prometheus-stack, the Spark Operator) afterwards.

Operator objects go before their operator: the ScaledObject while KEDA still runs (KEDA
holds a finalizer on it), the GeoPulse monitoring objects while the Prometheus
Operator still runs, and the SparkApplication while the Spark Operator still runs (it
stops the driver, and the driver's executor goes with it). Prometheus keeps its data on the node's own disk (no volume), so
monitoring leaves no EBS volume behind; the volume checks below cover all namespaces
anyway.
#>
param(
    [string]$Region = 'us-east-1',
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$terraformDir = Join-Path $repoRoot 'infra\terraform\aws'
$namespace = 'geopulse'
$kafkaNamespace = 'kafka'
$monitoringNamespace = 'monitoring'

$context = & kubectl config current-context
if ($LASTEXITCODE -ne 0) {
    throw 'kubectl has no current context.'
}
if ($context -notlike "*:cluster/$ClusterName") {
    throw "kubectl points at '$context', not the EKS cluster '$ClusterName'."
}

function Remove-Overlay {
    param([string]$Folder)
    $yaml = & kubectl kustomize --load-restrictor LoadRestrictionsNone (Join-Path $PSScriptRoot $Folder)
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to render the $Folder manifests."
    }
    ($yaml -join "`n") | & kubectl delete --ignore-not-found --wait=true -f -
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to delete the $Folder resources."
    }
}

# Objects under this session's checkpoint prefix (the trailing / keeps other sessions'
# prefixes that merely start with the same characters out of the count). Counted with
# 'aws s3 ls --summarize', which totals every page of results; list-objects-v2's KeyCount
# is lost when the CLI joins pages and comes back as "None".
function Get-CheckpointObjectCount {
    $summary = & aws s3 ls "s3://$dataBucket/$checkpointPrefix/" --recursive --summarize --region $Region
    if ($LASTEXITCODE -gt 1) {
        throw 'Could not list the Spark checkpoint on S3. Is the AWS CLI signed in? (aws login)'
    }
    $line = @($summary | Where-Object { $_ -match 'Total Objects:\s*(\d+)' }) | Select-Object -Last 1
    if ("$line" -notmatch 'Total Objects:\s*(\d+)') {
        throw 'Could not count the Spark checkpoint objects on S3.'
    }
    return [int]$Matches[1]
}

function Wait-Empty {
    param([string[]]$KubectlArgs, [string]$What, [int]$Seconds = 300)
    $items = @()
    for ($i = 0; $i -lt ($Seconds / 5); $i++) {
        $items = @(& kubectl @KubectlArgs -o name)
        if ($LASTEXITCODE -ne 0) {
            throw "Could not list $What."
        }
        if ($items.Count -eq 0) {
            return
        }
        Start-Sleep -Seconds 5
    }
    throw "$What still exist after $Seconds seconds: $($items -join ', ')"
}

# This session's Spark checkpoint on S3, from Terraform (deleted in step 6).
Push-Location $terraformDir
try {
    $dataBucket = & terraform output -raw data_bucket_name
    if ($LASTEXITCODE -ne 0 -or -not $dataBucket) {
        throw 'Could not read data_bucket_name from Terraform.'
    }
    $checkpointPrefix = & terraform output -raw spark_checkpoint_prefix
    if ($LASTEXITCODE -ne 0 -or $checkpointPrefix -notmatch '^checkpoints/live-stats/session-[0-9a-f]+$') {
        throw 'Could not read spark_checkpoint_prefix from Terraform.'
    }
} finally {
    Pop-Location
}

# 1. The writer's ScaledObject, while KEDA still runs. KEDA then deletes its autoscaler
#    (keda-hpa-geopulse-kafka-writer) and leaves the writer as it is.
Remove-Overlay 'autoscaling'
Wait-Empty @('-n', $namespace, 'get', 'hpa') 'Autoscalers in geopulse' 120

# 2. The GeoPulse monitoring objects (scrape targets, alert rules, dashboard).
Remove-Overlay 'monitoring'

# 3. Ingress. The controller deletes the ALB, its target groups and security groups,
#    then releases the Ingress, so --wait returns only after the ALB is gone.
& kubectl -n $namespace delete ingress --all --wait=true --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw ('The Ingress was not deleted, so the ALB may still exist. Check ' +
        'kubectl -n kube-system logs deployment/aws-load-balancer-controller before destroying.')
}

# 4. The API (stops publishing to Kafka), then the writer.
Remove-Overlay 'api'
Remove-Overlay 'writer'

# 5. The Spark job, while the Spark Operator still runs: wait until its driver and
#    executor pods have stopped, so nothing writes to Redis or the checkpoint any more.
#    Then Redis (its volume claim goes in step 10, with the others). The Pod Identity
#    check pod normally deletes itself; removed here in case it was interrupted.
Remove-Overlay 'spark'
Wait-Empty @('-n', $namespace, 'get', 'pods', '-l', 'sparkoperator.k8s.io/app-name=geopulse-live-statistics') 'Spark pods' 180
Remove-Overlay 'spark-s3-check'
Remove-Overlay 'redis'

# 6. This session's checkpoint on S3. Only this prefix: other sessions' checkpoints (if
#    any are left) expire through the bucket's lifecycle rule, and the lake/ prefix is
#    never touched.
& aws s3 rm "s3://$dataBucket/$checkpointPrefix/" --recursive --only-show-errors --region $Region
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to delete the Spark checkpoint from S3.'
}
$remaining = Get-CheckpointObjectCount
if ($remaining -ne 0) {
    throw "$remaining checkpoint objects are still on S3."
}

# 7. Kafka topics first, while the Strimzi entity operator is still running: each
#    KafkaTopic carries a finalizer that only that operator removes. Then the Kafka
#    cluster and its broker pool.
& kubectl -n $kafkaNamespace delete kafkatopic --all --wait=true --timeout=180s
if ($LASTEXITCODE -ne 0) {
    throw ('The Kafka topics were not deleted. Check that the entity operator is running: ' +
        "kubectl -n $kafkaNamespace get pods")
}
& kubectl -n $kafkaNamespace delete kafka/geopulse kafkanodepool/brokers --ignore-not-found --wait=true --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to delete the Kafka cluster.'
}

# 8. Wait until every Kafka pod (brokers, entity operator) has stopped, so no pod still
#    holds a broker volume.
Wait-Empty @('-n', $kafkaNamespace, 'get', 'pods', '-l', 'strimzi.io/cluster=geopulse') 'Kafka pods'

# 9. Citus.
Remove-Overlay 'citus-bootstrap'
Remove-Overlay 'citus'

# 10. Volume claims. StatefulSets keep their claims, and so does Strimzi
#    (deleteClaim: false). Deleting a claim deletes its EBS volume (reclaim policy
#    Delete). The monitoring namespace should have none; it is included in case.
foreach ($ns in @($namespace, $kafkaNamespace, $monitoringNamespace)) {
    & kubectl -n $ns delete pvc --all --wait=true --timeout=300s
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to delete the volume claims in $ns."
    }
}

# 11. Volume deletion in AWS is asynchronous: wait until no PersistentVolumes remain.
Wait-Empty @('get', 'pv') 'PersistentVolumes'

# 12. Final check across all namespaces.
Write-Host '--- Ingresses (expect none)'
& kubectl get ingress -A
Write-Host '--- LoadBalancer Services (expect none)'
$services = (& kubectl get svc -A -o json) -join "`n" | ConvertFrom-Json
@($services.items | Where-Object { $_.spec.type -eq 'LoadBalancer' }) |
    ForEach-Object { "$($_.metadata.namespace)/$($_.metadata.name)" }
Write-Host '--- KEDA ScaledObjects (expect none)'
& kubectl get scaledobject -A
Write-Host '--- GeoPulse monitoring objects (expect none)'
& kubectl -n $monitoringNamespace get servicemonitor/geopulse-api podmonitor/geopulse-kafka-exporter `
    podmonitor/geopulse-kafka-brokers prometheusrule/geopulse-phase6 configmap/geopulse-eks-dashboard --ignore-not-found
Write-Host '--- Kafka resources (expect none)'
& kubectl get kafka,kafkanodepool,kafkatopic -A
Write-Host '--- SparkApplications and Spark pods (expect none)'
& kubectl get sparkapplication -A
& kubectl -n $namespace get pods -l 'spark-role in (driver,executor)'
Write-Host '--- Redis (expect none)'
& kubectl -n $namespace get statefulset geopulse-phase3-redis --ignore-not-found
Write-Host "--- Objects in this session's Spark checkpoint on S3 (expect 0)"
Get-CheckpointObjectCount
Write-Host '--- PersistentVolumeClaims (expect none)'
& kubectl get pvc -A
Write-Host '--- PersistentVolumes (expect none)'
& kubectl get pv
Write-Host ''
Write-Host 'App removed. Next, in infra/terraform/aws: terraform plan -destroy -out=tfplan-destroy'
