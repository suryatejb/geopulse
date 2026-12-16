<#
Deploys GeoPulse (Citus, Kafka, the Kafka writer and its autoscaling, the monitoring
objects, Redis, the Spark live-statistics job, the lake archiver, the API and its ALB,
and Airflow) to the EKS cluster built by infra/terraform/aws. Run it after `terraform
apply` and the `configure_kubectl` command. Terraform has already installed the
Strimzi operator, KEDA, kube-prometheus-stack and the Spark Operator, and created the
Glue database and the lake's service account.

Order matters:
- The lake's permissions are checked first (lake-query pod, streaming/lake_check.py:
  allowed in this session's lake prefix, archiver checkpoint and Glue database; refused
  everywhere else), so a permissions problem stops the deploy within minutes, before
  anything else is created.
- Citus must be ready and bootstrapped (workers registered, distributed pings table
  created) before the writer or the API starts, or they create a plain pings table.
- Kafka and its topics must be ready before the writer and the API: automatic topic
  creation is off, and the API connects to Kafka when it starts.
- The writer starts before the API, so pings are stored from the first one.
- The KEDA ScaledObject needs the writer Deployment it scales; the monitoring objects
  (scrape targets, alert rules, dashboard) need the Prometheus Operator. Both come
  after the writer and before the API.
- Redis comes before the Spark job (which writes to it) and the API (which reads it).
- The Spark job needs Kafka, Redis and its S3 checkpoint permissions. Those are proved
  first by spark-s3-check.ps1 (a pod with the job's image and service account), so a
  permissions problem shows up as one clear error, not as a failing Spark job.
- The lake archiver needs Kafka (it reads the pings topic from the start, so it misses
  nothing however late it starts) and the lake permissions.
- Airflow comes last: its DAG starts lake jobs, which need the archived table.
  -SkipAirflow leaves it out (the Stage 7 load test does not use it).

Nothing private is stored in Git: the ECR registry and the data bucket (both contain the
AWS account ID) and the allowed CIDRs (your IP) are filled into the manifests at deploy
time. No Secret value is read or printed: Airflow's come from a Secret Terraform made.
#>
param(
    [string]$Region = 'us-east-1',
    [string]$ClusterName = 'geopulse',
    [switch]$SkipAirflow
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

# Fills in the values that must not be committed, and refuses to apply if one is missing.
# A placeholder is a whole word such as __ECR_REGISTRY__; Airflow's settings
# (AIRFLOW__CORE__EXECUTOR) also contain double underscores but are part of a longer
# word, so the check skips them.
function Set-Placeholders {
    param([string]$Yaml)
    $Yaml = $Yaml.Replace('__ECR_REGISTRY__', $registry)
    $Yaml = $Yaml.Replace('__SPARK_IMAGE_TAG__', $sparkTag)
    $Yaml = $Yaml.Replace('__AIRFLOW_IMAGE_TAG__', $airflowTag)
    $Yaml = $Yaml.Replace('__SPARK_CHECKPOINT_LOCATION__', $checkpointLocation)
    $Yaml = $Yaml.Replace('__ARCHIVER_CHECKPOINT_LOCATION__', $archiverCheckpoint)
    $Yaml = $Yaml.Replace('__LAKE_WAREHOUSE__', $lakeWarehouse)
    $Yaml = $Yaml.Replace('__LAKE_DATABASE__', $lakeDatabase)
    $Yaml = $Yaml.Replace('__IMAGE_TAG__', $tag)
    $Yaml = $Yaml.Replace('__ALLOWED_CIDRS__', $cidrs)
    if ($Yaml -cmatch '(?<![A-Za-z0-9])__[A-Z][A-Z_]*__(?![A-Za-z0-9])') {
        throw "A placeholder was not filled in: $($Matches[0])"
    }
    return $Yaml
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
    # This session's Spark checkpoint (s3a://<data bucket>/checkpoints/live-stats/session-<id>).
    $checkpointLocation = & terraform output -raw spark_checkpoint_location
    if ($LASTEXITCODE -ne 0 -or $checkpointLocation -notlike 's3a://*') {
        throw 'Could not read spark_checkpoint_location from Terraform. Run terraform apply first.'
    }
    $dataBucket = & terraform output -raw data_bucket_name
    if ($LASTEXITCODE -ne 0 -or -not $dataBucket) {
        throw 'Could not read data_bucket_name from Terraform. Run terraform apply first.'
    }
    # The lake (Stage 6): s3://<data bucket>/lake/session-<id>, its Glue database, and
    # the archiver's checkpoint (s3a://<data bucket>/checkpoints/archiver/session-<id>).
    $lakeWarehouse = & terraform output -raw lake_warehouse
    if ($LASTEXITCODE -ne 0 -or $lakeWarehouse -notlike 's3://*/lake/session-*') {
        throw 'Could not read lake_warehouse from Terraform. Run terraform apply first.'
    }
    $lakeDatabase = & terraform output -raw lake_database
    if ($LASTEXITCODE -ne 0 -or $lakeDatabase -notmatch '^[a-z][a-z0-9_]*$') {
        throw 'Could not read lake_database from Terraform. Run terraform apply first.'
    }
    $archiverCheckpoint = & terraform output -raw archiver_checkpoint_location
    if ($LASTEXITCODE -ne 0 -or $archiverCheckpoint -notlike 's3a://*/checkpoints/archiver/session-*') {
        throw 'Could not read archiver_checkpoint_location from Terraform. Run terraform apply first.'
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

# 3. API image (also used by the writer): built and pushed by push-image.ps1, tagged
#    with the last commit that changed app/, Dockerfile, requirements.txt or
#    .dockerignore; skipped if that tag is already in ECR. The last line it returns is
#    the full image name.
$image = @(& (Join-Path $PSScriptRoot 'push-image.ps1') -Region $Region)[-1]
if ($image -notlike "$registry/geopulse-api:*") {
    throw "push-image.ps1 did not return an image name."
}
$tag = $image.Split(':')[-1]

# Spark image (tagged the same way, from app/, streaming/ and Dockerfile.streaming).
$sparkImage = @(& (Join-Path $PSScriptRoot 'push-image.ps1') -Region $Region -Image spark)[-1]
if ($sparkImage -notlike "$registry/geopulse-spark:*") {
    throw "push-image.ps1 did not return a Spark image name."
}
$sparkTag = $sparkImage.Split(':')[-1]

# Airflow image (from infra/airflow).
$airflowImage = @(& (Join-Path $PSScriptRoot 'push-image.ps1') -Region $Region -Image airflow)[-1]
if ($airflowImage -notlike "$registry/geopulse-airflow:*") {
    throw "push-image.ps1 did not return an Airflow image name."
}
$airflowTag = $airflowImage.Split(':')[-1]

# The data bucket is created once by the bootstrap stack, not by the cluster stack.
# (Local 'Continue': Windows PowerShell 5.1 turns redirected stderr into a stopping error.)
$bucketFound = & {
    $ErrorActionPreference = 'Continue'
    & aws s3api head-bucket --bucket $dataBucket --region $Region 2>$null | Out-Null
    $LASTEXITCODE -eq 0
}
if (-not $bucketFound) {
    throw 'The data bucket for the Spark checkpoint does not exist. Apply infra/terraform/aws/bootstrap first.'
}

# 4. The lake's permissions, before anything else is deployed. The lake-query pod has the
#    lake jobs' image and service account; lake_check.py runs in it and prints one line
#    per check (no credentials, no bucket name). The pod stays up for the tests.
#    It is recreated on every run: it holds no data, and changing a running pod's image
#    restarts its container a few seconds later, which would kill a check that had
#    already started in the old container (the wait below would see the old one Ready).
& kubectl -n $namespace delete pod geopulse-lake-query --ignore-not-found --wait=true --timeout=180s
if ($LASTEXITCODE -ne 0) {
    throw "The old lake-query pod was not deleted. Check: kubectl -n $namespace describe pod geopulse-lake-query"
}
Invoke-KubectlApply (Set-Placeholders (Get-RenderedManifests 'lake-query')) 'the lake-query pod'
& kubectl -n $namespace wait pod/geopulse-lake-query --for=condition=Ready --timeout=600s
if ($LASTEXITCODE -ne 0) {
    throw "The lake-query pod did not start. Check: kubectl -n $namespace describe pod geopulse-lake-query"
}
Write-Host '--- Lake permission check (Glue and S3, Pod Identity)'
$lakeCheck = @(& kubectl -n $namespace exec geopulse-lake-query -- python -m streaming.lake_check)
$lakeCheckExit = $LASTEXITCODE
$lakeCheck | ForEach-Object { Write-Host $_ }
if (-not ($lakeCheck -match '^RESULT: ')) {
    throw "The lake permission check did not finish (exit code $lakeCheckExit, no RESULT line). Nothing after this step was deployed. Check: kubectl -n $namespace describe pod geopulse-lake-query, then rerun deploy.ps1."
}
if ($lakeCheckExit -ne 0 -or -not ($lakeCheck -contains 'RESULT: PASS')) {
    throw 'The lake permission check failed (see above). Nothing after this step was deployed; run remove.ps1, then fix the permissions in infra/terraform/aws/lake.tf.'
}

# 4b. Citus coordinator and two workers, each on a 20Gi gp3 volume.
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

# 6. Kafka: three brokers on 20Gi gp3 volumes, then the pings and pings-dlq topics.
#    The Strimzi operator (installed by Terraform) turns these objects into pods.
& kubectl -n kafka rollout status deployment/strimzi-cluster-operator --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw 'The Strimzi operator is not running. Check: kubectl -n kafka get pods'
}
Invoke-KubectlApply (Get-RenderedManifests 'kafka') 'the Kafka cluster and topics'
& kubectl -n kafka wait kafka/geopulse --for=condition=Ready --timeout=900s
if ($LASTEXITCODE -ne 0) {
    throw ('Kafka did not become ready. Check: kubectl -n kafka get pods,pvc and ' +
        'kubectl -n kafka logs deployment/strimzi-cluster-operator')
}
& kubectl -n kafka wait kafkatopic/pings kafkatopic/pings-dlq --for=condition=Ready --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw 'The Kafka topics did not become ready. Check: kubectl -n kafka get kafkatopic'
}

# 7. The writer: reads pings from Kafka and stores them in Citus.
Invoke-KubectlApply (Set-Placeholders (Get-RenderedManifests 'writer')) 'the Kafka writer'
& kubectl -n $namespace rollout status deployment/geopulse-kafka-writer --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw "The writer did not become ready. Check: kubectl -n $namespace logs deployment/geopulse-kafka-writer"
}

# 8. Writer autoscaling: KEDA (installed by Terraform) must be running, then the
#    ScaledObject. KEDA creates the autoscaler keda-hpa-geopulse-kafka-writer from it.
foreach ($deployment in @('keda-operator', 'keda-operator-metrics-apiserver', 'keda-admission-webhooks')) {
    & kubectl -n keda rollout status "deployment/$deployment" --timeout=300s
    if ($LASTEXITCODE -ne 0) {
        throw "KEDA ($deployment) is not running. Check: kubectl -n keda get pods"
    }
}
Invoke-KubectlApply (Get-RenderedManifests 'autoscaling') 'the writer ScaledObject'
& kubectl -n $namespace wait scaledobject/geopulse-kafka-writer --for=condition=Ready --timeout=180s
if ($LASTEXITCODE -ne 0) {
    throw "The ScaledObject did not become ready. Check: kubectl -n $namespace describe scaledobject geopulse-kafka-writer"
}

# 9. Monitoring objects: scrape targets (API, Kafka Exporter, brokers), the Phase 6 alert
#    rules and the dashboard. The Prometheus Operator (installed by Terraform) must be
#    running; its admission webhook checks the alert rules when they are applied.
& kubectl -n monitoring rollout status deployment/geopulse-monitoring-kube-p-operator --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw 'The Prometheus Operator is not running. Check: kubectl -n monitoring get pods'
}
Invoke-KubectlApply (Get-RenderedManifests 'monitoring') 'the monitoring objects'

# 10. Redis, on a 5Gi gp3 volume: the live area statistics.
Invoke-KubectlApply (Get-RenderedManifests 'redis') 'Redis'
& kubectl -n $namespace rollout status statefulset/geopulse-phase3-redis --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw "Redis did not become ready. Check: kubectl -n $namespace describe pod geopulse-phase3-redis-0"
}

# 11. The Spark job. The Spark Operator (installed by Terraform) must be running, and its
#    service account must reach the checkpoint prefix on S3 (Pod Identity check), then
#    the SparkApplication: the operator starts the driver, the driver starts the executor.
foreach ($deployment in @('geopulse-spark-operator-controller', 'geopulse-spark-operator-webhook')) {
    & kubectl -n spark-operator rollout status "deployment/$deployment" --timeout=300s
    if ($LASTEXITCODE -ne 0) {
        throw "The Spark Operator ($deployment) is not running. Check: kubectl -n spark-operator get pods"
    }
}
& (Join-Path $PSScriptRoot 'spark-s3-check.ps1') -Region $Region -ClusterName $ClusterName
Invoke-KubectlApply (Set-Placeholders (Get-RenderedManifests 'spark')) 'the Spark live-statistics job'
& kubectl -n $namespace wait sparkapplication/geopulse-live-statistics `
    '--for=jsonpath={.status.applicationState.state}=RUNNING' --timeout=600s
if ($LASTEXITCODE -ne 0) {
    throw ("The Spark job is not running. Check: kubectl -n $namespace describe " +
        'sparkapplication geopulse-live-statistics, and the driver log.')
}
$executorReady = $false
for ($i = 0; ($i -lt 60) -and (-not $executorReady); $i++) {
    $ready = & kubectl -n $namespace get pods -l 'spark-role=executor,sparkoperator.k8s.io/app-name=geopulse-live-statistics' `
        -o 'jsonpath={.items[*].status.containerStatuses[0].ready}'
    $executorReady = ("$ready" -match 'true')
    if (-not $executorReady) {
        Start-Sleep -Seconds 5
    }
}
if (-not $executorReady) {
    throw "The Spark executor did not start. Check: kubectl -n $namespace get pods -l spark-role=executor"
}

# 11b. The lake archiver (Stage 6): Kafka -> the raw_pings Iceberg table, once a minute.
Invoke-KubectlApply (Set-Placeholders (Get-RenderedManifests 'lake')) 'the lake archiver'
& kubectl -n $namespace wait sparkapplication/geopulse-lake-archiver `
    '--for=jsonpath={.status.applicationState.state}=RUNNING' --timeout=600s
if ($LASTEXITCODE -ne 0) {
    throw ("The archiver is not running. Check: kubectl -n $namespace describe " +
        'sparkapplication geopulse-lake-archiver, and the driver log.')
}
$executorReady = $false
for ($i = 0; ($i -lt 60) -and (-not $executorReady); $i++) {
    $ready = & kubectl -n $namespace get pods -l 'spark-role=executor,sparkoperator.k8s.io/app-name=geopulse-lake-archiver' `
        -o 'jsonpath={.items[*].status.containerStatuses[0].ready}'
    $executorReady = ("$ready" -match 'true')
    if (-not $executorReady) {
        Start-Sleep -Seconds 5
    }
}
if (-not $executorReady) {
    throw "The archiver's executor did not start. Check: kubectl -n $namespace get pods -l spark-role=executor"
}

# 12. API (publishing pings to Kafka, reading live statistics from Redis) and its Ingress
#    (the AWS Load Balancer Controller turns the Ingress into an ALB).
Invoke-KubectlApply (Set-Placeholders (Get-RenderedManifests 'api')) 'the API and its Ingress'
& kubectl -n $namespace rollout status deployment/geopulse-api --timeout=300s
if ($LASTEXITCODE -ne 0) {
    throw "The API did not become ready. Check: kubectl -n $namespace describe pods -l app=geopulse-api"
}

# 13. Wait for the ALB address.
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

# 14. Airflow (Stage 6): the nightly lake batch. One pod (API server, scheduler, DAG
#     processor) on a 2Gi gp3 volume; its Secret and namespace come from Terraform.
#     -SkipAirflow leaves it out: the load test (Stage 7) does not use it, and its
#     requests stay free for the writers at their peak.
if ($SkipAirflow) {
    Write-Host 'Airflow skipped (-SkipAirflow).'
} else {
    Invoke-KubectlApply (Set-Placeholders (Get-RenderedManifests 'airflow')) 'Airflow'
    & kubectl -n airflow rollout status deployment/geopulse-airflow --timeout=600s
    if ($LASTEXITCODE -ne 0) {
        throw 'Airflow did not become ready. Check: kubectl -n airflow describe pods, and kubectl -n airflow logs deployment/geopulse-airflow -c init'
    }
}

Write-Host ''
Write-Host "GeoPulse API: http://$hostname/health"
Write-Host 'A new ALB can take a few more minutes before its address resolves and its targets are healthy.'
if (-not $SkipAirflow) {
    Write-Host 'Airflow UI (this computer only): kubectl -n airflow port-forward --address 127.0.0.1 service/geopulse-airflow 8080:8080'
}
