<#
Deploys the GeoPulse core app (Citus, API, ALB) to the EKS cluster built by
infra/terraform/aws. Run it after `terraform apply` and the `configure_kubectl` command.

Order matters: Citus must be ready and bootstrapped (workers registered, distributed
pings table created) before the API starts, or the API creates a plain pings table.

Nothing private is stored in Git: the ECR registry (contains the AWS account ID) and the
allowed CIDRs (your IP) are filled into the manifests at deploy time.
#>
param(
    [string]$Region = 'us-east-1',
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
# Send kubectl text input as UTF-8 (Windows PowerShell 5.1 defaults to ASCII).
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$terraformDir = Join-Path $repoRoot 'infra\terraform\aws'
$namespace = 'geopulse'

foreach ($tool in @('aws', 'docker', 'git', 'kubectl', 'terraform')) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
        throw "$tool was not found on PATH."
    }
}

function Get-RenderedManifests {
    param([string]$Folder)
    # The overlays reuse manifests from ..\phase4, which kustomize only allows with this flag.
    $yaml = & kubectl kustomize --load-restrictor LoadRestrictionsNone (Join-Path $PSScriptRoot $Folder)
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to render the $Folder manifests."
    }
    return ($yaml -join "`n")
}

function Invoke-KubectlApply {
    param([string]$Yaml, [string]$What)
    $Yaml | & kubectl apply -f -
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to apply $What."
    }
}

# 1. kubectl must point at the EKS cluster, not the local kind cluster.
$context = & kubectl config current-context
if ($LASTEXITCODE -ne 0) {
    throw 'kubectl has no current context.'
}
if ($context -notlike "*:cluster/$ClusterName") {
    throw "kubectl points at '$context'. Run the configure_kubectl command from 'terraform output' first."
}

# 2. Values that must not be committed.
$account = & aws sts get-caller-identity --query Account --output text
if ($LASTEXITCODE -ne 0) {
    throw 'The AWS CLI is not signed in. Run aws login.'
}
$registry = "$account.dkr.ecr.$Region.amazonaws.com"

Push-Location $terraformDir
try {
    $cidrsJson = & terraform output -json api_allowed_cidrs
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read api_allowed_cidrs from Terraform. Run terraform apply first.'
    }
} finally {
    Pop-Location
}
# ForEach-Object unrolls the list: Windows PowerShell 5.1's ConvertFrom-Json returns a
# JSON array as one object, which would otherwise join to the text "System.Object[]".
$cidrs = @(($cidrsJson -join '') | ConvertFrom-Json | ForEach-Object { $_ }) -join ','
if ($cidrs -notmatch '^[0-9a-fA-F:.]+/[0-9]+(,[0-9a-fA-F:.]+/[0-9]+)*$') {
    throw "api_allowed_cidrs did not parse into a CIDR list: '$cidrs'"
}

# 3. API image: built and pushed by push-image.ps1 (skipped if this commit's tag is
#    already in ECR). The last line it returns is the full image name.
$image = @(& (Join-Path $PSScriptRoot 'push-image.ps1') -Region $Region)[-1]
if ($image -notlike "$registry/geopulse-api:*") {
    throw "push-image.ps1 did not return an image name."
}
$tag = $image.Split(':')[-1]

# 4. Citus coordinator and two workers, each on a 20Gi gp3 volume.
Invoke-KubectlApply (Get-RenderedManifests 'citus') 'Citus'
foreach ($set in @('geopulse-citus-coordinator', 'geopulse-citus-workers')) {
    & kubectl -n $namespace rollout status "statefulset/$set" --timeout=600s
    if ($LASTEXITCODE -ne 0) {
        throw "$set did not become ready. Check: kubectl -n $namespace describe pods -l app=geopulse-citus"
    }
}

# 5. Register the workers and create the distributed pings table. The SQL is idempotent.
Invoke-KubectlApply (Get-RenderedManifests 'citus-bootstrap') 'the Citus bootstrap job'
& kubectl -n $namespace wait --for=condition=complete job/geopulse-citus-bootstrap --timeout=300s
if ($LASTEXITCODE -ne 0) {
    & kubectl -n $namespace logs job/geopulse-citus-bootstrap --all-containers=true
    throw 'The Citus bootstrap job did not complete.'
}

# 6. API and its Ingress (the AWS Load Balancer Controller turns the Ingress into an ALB).
$apiYaml = Get-RenderedManifests 'api'
$apiYaml = $apiYaml.Replace('__ECR_REGISTRY__', $registry)
$apiYaml = $apiYaml.Replace('__IMAGE_TAG__', $tag)
$apiYaml = $apiYaml.Replace('__ALLOWED_CIDRS__', $cidrs)
if ($apiYaml -match '__[A-Z_]+__') {
    throw "A placeholder was not filled in: $($Matches[0])"
}
Invoke-KubectlApply $apiYaml 'the API and its Ingress'
& kubectl -n $namespace rollout status deployment/geopulse-api --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw "The API did not become ready. Check: kubectl -n $namespace describe pods -l app=geopulse-api"
}

# 7. Wait for the ALB address.
$hostname = ''
for ($i = 0; ($i -lt 60) -and (-not $hostname); $i++) {
    $hostname = & kubectl -n $namespace get ingress geopulse-api `
        -o 'jsonpath={.status.loadBalancer.ingress[0].hostname}'
    if (-not $hostname) {
        Start-Sleep -Seconds 5
    }
}
if (-not $hostname) {
    & kubectl -n $namespace describe ingress geopulse-api
    throw ('No ALB address after 5 minutes. See the Ingress events above and: ' +
        'kubectl -n kube-system logs deployment/aws-load-balancer-controller')
}

Write-Host ''
Write-Host "GeoPulse API: http://$hostname/health"
Write-Host 'A new ALB can take a few more minutes before its address resolves and its targets are healthy.'
