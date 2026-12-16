<#
Removes GeoPulse (autoscaling, monitoring objects, API, writer, Kafka, Citus) from EKS
before `terraform destroy`.

Why this exists: Terraform did not create the ALB or the database and Kafka volumes;
Kubernetes did. If the cluster is destroyed first, they are left behind, keep costing
money, and can block the VPC from being deleted. This script removes them in a safe
order and waits until AWS has actually deleted them. Terraform removes the operators
(Strimzi, KEDA, kube-prometheus-stack) afterwards.

Operator objects go before their operator: the ScaledObject while KEDA still runs (KEDA
holds a finalizer on it), and the GeoPulse monitoring objects while the Prometheus
Operator still runs. Prometheus keeps its data on the node's own disk (no volume), so
monitoring leaves no EBS volume behind; the volume checks below cover all namespaces
anyway.
#>
param(
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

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

# 5. Kafka topics first, while the Strimzi entity operator is still running: each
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

# 6. Wait until every Kafka pod (brokers, entity operator) has stopped, so no pod still
#    holds a broker volume.
Wait-Empty @('-n', $kafkaNamespace, 'get', 'pods', '-l', 'strimzi.io/cluster=geopulse') 'Kafka pods'

# 7. Citus.
Remove-Overlay 'citus-bootstrap'
Remove-Overlay 'citus'

# 8. Volume claims. StatefulSets keep their claims, and so does Strimzi
#    (deleteClaim: false). Deleting a claim deletes its EBS volume (reclaim policy
#    Delete). The monitoring namespace should have none; it is included in case.
foreach ($ns in @($namespace, $kafkaNamespace, $monitoringNamespace)) {
    & kubectl -n $ns delete pvc --all --wait=true --timeout=300s
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to delete the volume claims in $ns."
    }
}

# 9. Volume deletion in AWS is asynchronous: wait until no PersistentVolumes remain.
Wait-Empty @('get', 'pv') 'PersistentVolumes'

# 10. Final check across all namespaces.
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
Write-Host '--- PersistentVolumeClaims (expect none)'
& kubectl get pvc -A
Write-Host '--- PersistentVolumes (expect none)'
& kubectl get pv
Write-Host ''
Write-Host 'App removed. Next, in infra/terraform/aws: terraform plan -destroy -out=tfplan-destroy'
