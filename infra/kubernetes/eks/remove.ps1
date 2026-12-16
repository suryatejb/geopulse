<#
Removes GeoPulse (the k6 load-test Job, Airflow, autoscaling, monitoring objects, API, writer, the Spark jobs,
the lake-query pod, Redis, Kafka, Citus) from EKS before `terraform destroy`, and deletes
this session's files from S3: the Spark checkpoints (live statistics and lake archiver)
and the lake's table files (lake/session-<id>/). The lake is reset every session; its
Glue database is deleted by `terraform destroy`.

Why this exists: Terraform did not create the ALB or the database and Kafka volumes;
Kubernetes did. If the cluster is destroyed first, they are left behind, keep costing
money, and can block the VPC from being deleted. This script removes them in a safe
order and waits until AWS has actually deleted them. Terraform removes the operators
(Strimzi, KEDA, kube-prometheus-stack, the Spark Operator) afterwards.

Operator objects go before their operator: the ScaledObject while KEDA still runs (KEDA
holds a finalizer on it), the GeoPulse monitoring objects while the Prometheus
Operator still runs, and every SparkApplication while the Spark Operator still runs (it
stops the driver, and the driver's executor goes with it). Airflow goes first, so it
cannot start a new SparkApplication while they are being removed. Prometheus keeps its data on the node's own disk (no volume), so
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
$airflowNamespace = 'airflow'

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

# Objects under one of this session's prefixes (the trailing / keeps other sessions'
# prefixes that merely start with the same characters out of the count). Counted with
# 'aws s3 ls --summarize', which totals every page of results; list-objects-v2's KeyCount
# is lost when the CLI joins pages and comes back as "None".
function Get-PrefixObjectCount {
    param([string]$Prefix)
    $summary = & aws s3 ls "s3://$dataBucket/$Prefix/" --recursive --summarize --region $Region
    if ($LASTEXITCODE -gt 1) {
        throw "Could not list $Prefix on S3. Is the AWS CLI signed in? (aws login)"
    }
    $line = @($summary | Where-Object { $_ -match 'Total Objects:\s*(\d+)' }) | Select-Object -Last 1
    if ("$line" -notmatch 'Total Objects:\s*(\d+)') {
        throw "Could not count the objects under $Prefix on S3."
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
    $archiverPrefix = & terraform output -raw archiver_checkpoint_prefix
    if ($LASTEXITCODE -ne 0 -or $archiverPrefix -notmatch '^checkpoints/archiver/session-[0-9a-f]+$') {
        throw 'Could not read archiver_checkpoint_prefix from Terraform.'
    }
    $lakePrefix = & terraform output -raw lake_prefix
    if ($LASTEXITCODE -ne 0 -or $lakePrefix -notmatch '^lake/session-[0-9a-f]+$') {
        throw 'Could not read lake_prefix from Terraform.'
    }
    $lakeDatabase = & terraform output -raw lake_database
    if ($LASTEXITCODE -ne 0 -or $lakeDatabase -notmatch '^[a-z][a-z0-9_]*$') {
        throw 'Could not read lake_database from Terraform.'
    }
} finally {
    Pop-Location
}

# Load test (Stage 7): the k6 Job and its script, so no load is still being sent while
# the app is removed. The loadgen node group itself is scaled to 0 with
# load-tests.ps1 -Test Loadgen -Nodes 0 (checked at the end).
& kubectl -n $namespace delete job -l app=geopulse-k6 --ignore-not-found --wait=true --timeout=120s
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to delete the k6 load-test Job.'
}
& kubectl -n $namespace delete configmap geopulse-k6-script --ignore-not-found
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to delete the k6 script ConfigMap.'
}

# 0. Airflow (Stage 6), so it starts no new SparkApplication. Its volume claim goes in
#    step 10, with the others; its namespace and Secret go with terraform destroy.
Remove-Overlay 'airflow'
Wait-Empty @('-n', $airflowNamespace, 'get', 'pods') 'Airflow pods' 180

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

# 5. Every SparkApplication (the live-statistics job, the lake archiver, and any lake job
#    a test or Airflow started), while the Spark Operator still runs: wait until all
#    driver and executor pods have stopped, so nothing writes to Redis, the lake or a
#    checkpoint any more. Then the lake-query pod and Redis (its volume claim goes in
#    step 10, with the others). The Pod Identity check pod normally deletes itself;
#    removed here in case it was interrupted.
& kubectl -n $namespace delete sparkapplication --all --wait=true --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to delete the SparkApplications. Check that the Spark Operator is running: kubectl -n spark-operator get pods'
}
Wait-Empty @('-n', $namespace, 'get', 'pods', '-l', 'spark-role in (driver,executor)') 'Spark pods' 180
Remove-Overlay 'spark-s3-check'
Remove-Overlay 'lake-query'
Remove-Overlay 'redis'

# 6. This session's files on S3: the two checkpoints and the lake's table files. Only
#    these prefixes: other sessions' files (if any are left) expire through the bucket's
#    lifecycle rules.
foreach ($prefix in @($checkpointPrefix, $archiverPrefix, $lakePrefix)) {
    & aws s3 rm "s3://$dataBucket/$prefix/" --recursive --only-show-errors --region $Region
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to delete $prefix from S3."
    }
    $remaining = Get-PrefixObjectCount $prefix
    if ($remaining -ne 0) {
        throw "$remaining objects are still under $prefix on S3."
    }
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
#    Delete). Airflow's claim holds its SQLite database and task logs. The monitoring
#    namespace should have none; it is included in case.
foreach ($ns in @($namespace, $kafkaNamespace, $monitoringNamespace, $airflowNamespace)) {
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
Write-Host '--- SparkApplications, Spark pods and the lake-query pod (expect none)'
& kubectl get sparkapplication -A
& kubectl -n $namespace get pods -l 'spark-role in (driver,executor)'
& kubectl -n $namespace get pod geopulse-lake-query --ignore-not-found
Write-Host '--- Airflow (expect none)'
& kubectl -n $airflowNamespace get deployment,pods,pvc --ignore-not-found
Write-Host '--- k6 load-test Job and pods (expect none)'
& kubectl -n $namespace get job,pods -l app=geopulse-k6 --ignore-not-found
Write-Host '--- Load generator nodes (expect none; if any: load-tests.ps1 -Test Loadgen -Nodes 0)'
& kubectl get nodes -l geopulse.io/pool=loadgen
Write-Host '--- Redis (expect none)'
& kubectl -n $namespace get statefulset geopulse-phase3-redis --ignore-not-found
Write-Host "--- Objects in this session's live-statistics checkpoint on S3 (expect 0)"
Get-PrefixObjectCount $checkpointPrefix
Write-Host "--- Objects in this session's archiver checkpoint on S3 (expect 0)"
Get-PrefixObjectCount $archiverPrefix
Write-Host "--- Objects in this session's lake prefix on S3 (expect 0)"
Get-PrefixObjectCount $lakePrefix
Write-Host "--- Tables in the Glue database $lakeDatabase (deleted with the database by terraform destroy)"
& aws glue get-tables --database-name $lakeDatabase --region $Region --query 'length(TableList)' --output text
Write-Host '--- PersistentVolumeClaims (expect none)'
& kubectl get pvc -A
Write-Host '--- PersistentVolumes (expect none)'
& kubectl get pv
Write-Host ''
Write-Host 'App removed. Next, in infra/terraform/aws: terraform plan -destroy -out=tfplan-destroy'
