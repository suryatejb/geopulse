<#
Proves, before the Spark job runs, that its service account (geopulse-spark) gets AWS
credentials from EKS Pod Identity and can use this session's checkpoint prefix on S3,
and nothing above it. Starts one pod with the Spark image (see spark-s3-check/), prints
its result, then deletes the pod and its ConfigMap.

Called by deploy.ps1 after the Spark Operator (which creates the service account) is
running; can also be run on its own. Needs the Spark image in ECR (push-image.ps1
-Image spark). Nothing private is printed: the bucket name is shown as <data-bucket>.

Exit code 0 only if every check passed.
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
$pod = 'geopulse-spark-s3-check'

$context = & kubectl config current-context
if ($LASTEXITCODE -ne 0 -or $context -notlike "*:cluster/$ClusterName") {
    throw "kubectl must point at the EKS cluster '$ClusterName'."
}

$account = & aws sts get-caller-identity --query Account --output text
if ($LASTEXITCODE -ne 0) {
    throw 'The AWS CLI is not signed in. Run aws login.'
}
$registry = "$account.dkr.ecr.$Region.amazonaws.com"

# The Spark image: returns at once if this tag is already in ECR.
$sparkImage = @(& (Join-Path $PSScriptRoot 'push-image.ps1') -Region $Region -Image spark)[-1]
if ($sparkImage -notlike "$registry/geopulse-spark:*") {
    throw 'push-image.ps1 did not return a Spark image name.'
}

Push-Location $terraformDir
try {
    $location = & terraform output -raw spark_checkpoint_location
    if ($LASTEXITCODE -ne 0 -or $location -notlike 's3a://*') {
        throw 'Could not read spark_checkpoint_location from Terraform. Run terraform apply first.'
    }
} finally {
    Pop-Location
}

& kubectl -n $namespace get serviceaccount geopulse-spark -o name | Out-Null
if ($LASTEXITCODE -ne 0) {
    throw 'The geopulse-spark service account does not exist. Is the Spark Operator installed?'
}

$yaml = (& kubectl kustomize (Join-Path $PSScriptRoot 'spark-s3-check')) -join "`n"
if ($LASTEXITCODE -ne 0) {
    throw 'Failed to render the spark-s3-check manifests.'
}
$yaml = $yaml.Replace('__ECR_REGISTRY__/geopulse-spark:__SPARK_IMAGE_TAG__', $sparkImage)
$yaml = $yaml.Replace('__SPARK_CHECKPOINT_LOCATION__', $location)
if ($yaml -cmatch '__[A-Z_]+__') {
    throw "A placeholder was not filled in: $($Matches[0])"
}

$passed = $false
try {
    & kubectl -n $namespace delete pod $pod --ignore-not-found --wait=true | Out-Null
    $yaml | & kubectl apply -f - | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to start the check pod.'
    }
    # The first start on a node pulls the Spark image (about 1 GB), so allow 5 minutes.
    $phase = ''
    for ($i = 0; $i -lt 100; $i++) {
        $phase = & kubectl -n $namespace get pod $pod -o 'jsonpath={.status.phase}'
        if ($phase -eq 'Succeeded' -or $phase -eq 'Failed') {
            break
        }
        Start-Sleep -Seconds 3
    }
    # Only the check's own lines, not Spark's start-up log.
    $lines = @(& kubectl -n $namespace logs $pod) |
        Where-Object { $_ -match '^(Pod Identity|Access keys|Session prefix|Write |List |Read |Delete |FAILED|RESULT)' }
    $lines | ForEach-Object { Write-Host $_ }
    $passed = ($phase -eq 'Succeeded') -and ($lines -contains 'RESULT: PASS')
    if (-not $passed) {
        Write-Host "Pod phase: $phase"
    }
} finally {
    $yaml | & kubectl delete --ignore-not-found --wait=true -f - | Out-Null
}
if (-not $passed) {
    throw 'The S3 checkpoint check failed; the Spark job would not be able to keep its checkpoint.'
}
