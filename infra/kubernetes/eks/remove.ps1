<#
Removes the GeoPulse core app from EKS before `terraform destroy`.

Why this exists: Terraform did not create the ALB or the database volumes; Kubernetes
did. If the cluster is destroyed first, they are left behind, keep costing money, and
can block the VPC from being deleted. This script removes them in a safe order and waits
until AWS has actually deleted them.
#>
param(
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$namespace = 'geopulse'

$context = & kubectl config current-context
if ($LASTEXITCODE -ne 0) {
    throw 'kubectl has no current context.'
}
if ($context -notlike "*:cluster/$ClusterName") {
    throw "kubectl points at '$context', not the EKS cluster '$ClusterName'."
}

# 1. Ingress first. The controller deletes the ALB, its target groups and security groups,
#    then releases the Ingress, so --wait returns only after the ALB is gone.
& kubectl -n $namespace delete ingress --all --wait=true --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw ('The Ingress was not deleted, so the ALB may still exist. Check ' +
        'kubectl -n kube-system logs deployment/aws-load-balancer-controller before destroying.')
}

# 2. App workloads, in reverse order of deployment.
foreach ($folder in @('api', 'citus-bootstrap', 'citus')) {
    $yaml = & kubectl kustomize --load-restrictor LoadRestrictionsNone (Join-Path $PSScriptRoot $folder)
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to render the $folder manifests."
    }
    ($yaml -join "`n") | & kubectl delete --ignore-not-found --wait=true -f -
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to delete the $folder resources."
    }
}

# 3. StatefulSets do not delete their volume claims. Deleting the claims deletes the EBS
#    volumes (reclaim policy Delete).
& kubectl -n $namespace delete pvc --all --wait=true --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to delete the volume claims.'
}

# 4. Volume deletion in AWS is asynchronous: wait until no PersistentVolumes remain.
$volumes = @()
for ($i = 0; $i -lt 60; $i++) {
    $volumes = @(& kubectl get pv -o name)
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not list PersistentVolumes.'
    }
    if ($volumes.Count -eq 0) {
        break
    }
    Start-Sleep -Seconds 5
}
if ($volumes.Count -ne 0) {
    throw "Volumes still exist after 5 minutes: $($volumes -join ', ')"
}

# 5. Final check across all namespaces.
Write-Host '--- Ingresses (expect none)'
& kubectl get ingress -A
Write-Host '--- LoadBalancer Services (expect none)'
$services = (& kubectl get svc -A -o json) -join "`n" | ConvertFrom-Json
@($services.items | Where-Object { $_.spec.type -eq 'LoadBalancer' }) |
    ForEach-Object { "$($_.metadata.namespace)/$($_.metadata.name)" }
Write-Host '--- PersistentVolumeClaims (expect none)'
& kubectl get pvc -A
Write-Host '--- PersistentVolumes (expect none)'
& kubectl get pv
Write-Host ''
Write-Host 'App removed. Next, in infra/terraform/aws: terraform plan -destroy -out=tfplan-destroy'
