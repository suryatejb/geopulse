<#
Builds a GeoPulse image and pushes it to ECR (repositories created by the bootstrap
stack). Called by deploy.ps1; can also be run on its own before the cluster exists, so
cluster time is not spent building.

  -Image api      The API (also used by the writer): Dockerfile -> geopulse-api
  -Image spark    The Spark jobs (live statistics, lake): Dockerfile.streaming -> geopulse-spark
  -Image airflow  Airflow with the nightly lake DAG: infra/airflow/Dockerfile -> geopulse-airflow

The tag is the last git commit that changed the image's inputs (the files its Dockerfile
copies, plus the Dockerfile and .dockerignore), so each tag maps to exactly one version
of the code, and commits that change only docs or infrastructure reuse the existing
image. ECR tags are immutable: an existing tag is reused, never rebuilt.

Returns the full image name (<registry>/<repository>:<tag>).
#>
param(
    [string]$Region = 'us-east-1',
    [ValidateSet('api', 'spark', 'airflow')]
    [string]$Image = 'api'
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path

# Everything the Dockerfile copies into the image, plus the files that control the build.
$settings = @{
    api   = @{
        Repository = 'geopulse-api'
        Dockerfile = 'Dockerfile'
        Inputs     = @('app', 'Dockerfile', 'requirements.txt', '.dockerignore')
    }
    spark = @{
        Repository = 'geopulse-spark'
        Dockerfile = 'Dockerfile.streaming'
        Inputs     = @('app', 'streaming', 'Dockerfile.streaming', '.dockerignore')
    }
    airflow = @{
        Repository = 'geopulse-airflow'
        Dockerfile = 'infra/airflow/Dockerfile'
        Inputs     = @('infra/airflow', '.dockerignore')
    }
}[$Image]
$repository = $settings.Repository
$imageInputs = $settings.Inputs

$dirty = & git -C $repoRoot status --porcelain -- @imageInputs
if ($LASTEXITCODE -ne 0) {
    throw 'git status failed.'
}
if ($dirty) {
    throw "Commit your changes to $($imageInputs -join ', ') first, so the image tag matches the code."
}
$tag = & git -C $repoRoot log -1 --abbrev=12 --format=%h -- @imageInputs
if ($LASTEXITCODE -ne 0 -or -not $tag) {
    throw 'Could not find the last commit that changed the image inputs.'
}

$account = & aws sts get-caller-identity --query Account --output text
if ($LASTEXITCODE -ne 0) {
    throw 'The AWS CLI is not signed in. Run aws login.'
}
$registry = "$account.dkr.ecr.$Region.amazonaws.com"
$imageName = "$registry/${repository}:$tag"

$existing = & aws ecr list-images --region $Region --repository-name $repository `
    --filter tagStatus=TAGGED --query "length(imageIds[?imageTag=='$tag'])" --output text
if ($LASTEXITCODE -ne 0) {
    throw 'Could not list images in ECR. Was the bootstrap stack applied? It creates the repositories.'
}
if ($existing -ne '0') {
    Write-Host "Image ${repository}:$tag is already in ECR; not rebuilding."
    return $imageName
}

Write-Host "Building ${repository}:$tag"
# Docker writes progress to stderr. Running it through cmd keeps Windows PowerShell 5.1
# from turning those lines into errors (which would stop the script).
$dockerfile = Join-Path $repoRoot $settings.Dockerfile
& cmd /c "docker build --platform linux/amd64 --file `"$dockerfile`" --tag `"$imageName`" `"$repoRoot`" 2>&1" | Out-Host
if ($LASTEXITCODE -ne 0) {
    throw 'docker build failed.'
}

# Log in and push with a throwaway Docker config folder, because:
# - Windows Credential Manager cannot store ECR tokens (they are too long; Docker reports
#   "The stub received bad data"), so the token is kept in a file in this folder instead;
# - Docker uses the Windows credential helper whenever it can find it on PATH, even if the
#   config names no store, so the helper's folder is left out of PATH here and docker.exe
#   is called by its full path;
# - the folder is deleted right after the push, so the token does not linger on disk.
# The password is piped inside cmd, never through PowerShell: piping it through Windows
# PowerShell 5.1 made ECR reject the login (HTTP 400 Bad Request).
$currentContext = & docker context show
if ($LASTEXITCODE -ne 0) {
    throw 'Docker is not available. Start Docker Desktop.'
}
$dockerExe = (Get-Command docker -CommandType Application | Select-Object -First 1).Source
$dockerBin = Split-Path $dockerExe -Parent
$dockerConfig = Join-Path ([IO.Path]::GetTempPath()) ('geopulse-docker-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $dockerConfig | Out-Null
$previousDockerConfig = $env:DOCKER_CONFIG
$previousPath = $env:PATH
try {
    $env:PATH = (($env:PATH -split ';') | Where-Object { $_ -and ($_.TrimEnd('\') -ne $dockerBin.TrimEnd('\')) }) -join ';'
    if (Get-Command docker-credential-wincred, docker-credential-desktop -ErrorAction SilentlyContinue) {
        throw 'A Docker credential helper is still on PATH; cannot log in to ECR safely.'
    }
    # Keep using the same Docker engine (Docker Desktop context) as the normal config.
    $userContexts = Join-Path $HOME '.docker\contexts'
    if (Test-Path $userContexts) {
        Copy-Item $userContexts $dockerConfig -Recurse
    }
    $config = @{ auths = @{}; currentContext = "$currentContext" } | ConvertTo-Json
    Set-Content -Path (Join-Path $dockerConfig 'config.json') -Value $config -Encoding Ascii
    $env:DOCKER_CONFIG = $dockerConfig

    & cmd /c "aws ecr get-login-password --region $Region | `"$dockerExe`" login --username AWS --password-stdin $registry 2>&1" | Out-Host
    if ($LASTEXITCODE -ne 0) {
        throw 'docker login to ECR failed.'
    }
    Write-Host "Pushing ${repository}:$tag"
    & cmd /c "`"$dockerExe`" push `"$imageName`" 2>&1" | Out-Host
    if ($LASTEXITCODE -ne 0) {
        throw 'docker push failed.'
    }
} finally {
    $env:PATH = $previousPath
    $env:DOCKER_CONFIG = $previousDockerConfig
    Remove-Item -Recurse -Force $dockerConfig -ErrorAction SilentlyContinue
}
return $imageName