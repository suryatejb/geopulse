<#
Streaming tests for GeoPulse on EKS (Stage 5: Redis and the Spark live-statistics job).
Run one test at a time, after deploy.ps1:

  S3Access       The Pod Identity check that deploy.ps1 runs before the Spark job: a pod
                 with the job's image and service account writes, lists, reads and
                 deletes a file under this session's checkpoint prefix, and is refused
                 when it lists the folder above it.
  LiveStats      (test a, and d) Simulator traffic through the ALB, then, for every full
                 UTC minute of the run, Spark's vehicle count and average speed per H3
                 cell (read through the ALB from /api/v1/stats/area, as the dashboard
                 does) are compared with the same values recomputed from the pings
                 stored in Citus. Also counts HTTP 502s: the simulator's failed pings,
                 the statistics requests, and the ALB's own 502 count from CloudWatch.
  DriverRestart  (test b) During traffic, delete the Spark driver pod. Shows the Spark
                 Operator starting a new driver, the job continuing from its S3
                 checkpoint (the new driver's first batch follows the old driver's last
                 one, and the checkpoint's metadata file keeps its original time; a fresh
                 start would begin at batch 0 with a new one), the time until the new
                 driver's first batch is stored on S3, and then the same
                 comparison with Citus for every minute of the run (nothing counted
                 twice, nothing missing).
  LateData       (test c) During traffic, send two pings for one test vehicle: one 20
                 seconds old and one 3 minutes old. Spark's watermark is 1 minute behind
                 the newest ping it has seen, so it counts the first and drops the
                 second; Citus stores both.

Spark's rule (streaming/aggregation.py): per H3 cell and UTC minute, each vehicle's
latest ping; vehicles = number of vehicles, average = mean of their latest speeds.
streaming_check.py recomputes exactly that from Citus.

Nothing here prints a password, a Secret, the bucket name or the ALB address: Citus is
queried through psql inside the coordinator pod (no password needed), Redis through
redis-cli inside its pod, S3 with your AWS CLI sign-in.

Example: .\infra\kubernetes\eks\streaming-tests.ps1 -Test LiveStats
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('S3Access', 'LiveStats', 'DriverRestart', 'LateData')]
    [string]$Test,
    [int]$Vehicles = 0,
    [int]$Duration = 0,
    [string]$Region = 'us-east-1',
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$terraformDir = Join-Path $repoRoot 'infra\terraform\aws'
$python = Join-Path $repoRoot '.venv\Scripts\python.exe'
$checker = Join-Path $PSScriptRoot 'streaming_check.py'
$namespace = 'geopulse'
$sparkApp = 'geopulse-live-statistics'
$redisPod = 'geopulse-phase3-redis-0'

# Defaults per test: (vehicles, seconds). Each vehicle sends one ping per second to a
# random place in the simulator's area (about 180 H3 cells), so with 50 vehicles each
# cell sees about 14 different vehicles per minute.
$defaults = @{
    S3Access      = @(0, 0)
    # 15,000 pings over 5 minutes: at least 4 full UTC minutes to compare.
    LiveStats     = @(50, 300)
    # 6 minutes: about 90 s before the driver is deleted, the rest during and after.
    DriverRestart = @(50, 360)
    # Steady traffic keeps Spark's watermark moving; the two test pings go after 90 s.
    LateData      = @(20, 240)
}
if ($Vehicles -le 0) { $Vehicles = $defaults[$Test][0] }
if ($Duration -le 0) { $Duration = $defaults[$Test][1] }

$context = & kubectl config current-context
if ($LASTEXITCODE -ne 0 -or $context -notlike "*:cluster/$ClusterName") {
    throw "kubectl must point at the EKS cluster '$ClusterName'."
}
if (($Test -ne 'S3Access') -and -not (Test-Path -LiteralPath $python)) {
    throw "The project virtual environment is missing: $python"
}

# ---------------------------------------------------------------- helpers

function Get-Now {
    return (Get-Date).ToUniversalTime().ToString('HH:mm:ss')
}

function Get-Epoch {
    return [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
}

function Get-MinuteLabel {
    param([long]$Epoch)
    return [DateTimeOffset]::FromUnixTimeSeconds($Epoch).UtcDateTime.ToString('HH:mm')
}

function Write-Step {
    param([string]$Text)
    Write-Host "[$(Get-Now)] $Text"
}

# Runs a native command and returns its standard output; standard error is dropped and a
# failure is reported by exit code. (Windows PowerShell 5.1 turns redirected stderr into
# errors under 'Stop', hence the local 'Continue'.)
function Invoke-Quiet {
    param([string]$What, [scriptblock]$Command)
    $ErrorActionPreference = 'Continue'
    $output = & $Command 2>$null
    if ($LASTEXITCODE -ne 0) {
        throw "$What failed (exit code $LASTEXITCODE)."
    }
    return @($output)
}

function Invoke-Citus {
    param([string]$Sql)
    return Invoke-Quiet 'psql' {
        $Sql | & kubectl -n $namespace exec -i statefulset/geopulse-citus-coordinator -- `
            psql -U geopulse -d geopulse -At -v ON_ERROR_STOP=1
    }
}

function Get-AlbHost {
    $alb = & kubectl -n $namespace get ingress geopulse-api -o 'jsonpath={.status.loadBalancer.ingress[0].hostname}'
    if ($LASTEXITCODE -ne 0 -or -not $alb) {
        throw 'The ALB address is not available yet.'
    }
    return $alb
}

function Get-SparkState {
    $state = & kubectl -n $namespace get sparkapplication $sparkApp -o 'jsonpath={.status.applicationState.state}'
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the SparkApplication. Was deploy.ps1 run?'
    }
    return "$state"
}

function Assert-SparkRunning {
    $state = Get-SparkState
    if ($state -ne 'RUNNING') {
        throw "The Spark job is $state, not RUNNING. Check: kubectl -n $namespace describe sparkapplication $sparkApp"
    }
}

function Start-Simulator {
    param([string]$Alb)
    $id = [guid]::NewGuid().ToString('N')
    $out = Join-Path $env:TEMP "geopulse-sim-$id.out"
    $err = Join-Path $env:TEMP "geopulse-sim-$id.err"
    $arguments = "-m simulator.vehicle_simulator --vehicles $Vehicles --duration $Duration " +
        "--api-url http://$Alb/api/v1/pings"
    $process = Start-Process -FilePath $python -ArgumentList $arguments -WorkingDirectory $repoRoot `
        -NoNewWindow -PassThru -RedirectStandardOutput $out -RedirectStandardError $err
    $null = $process.Handle   # keeps the exit code readable after the process ends
    return [pscustomobject]@{ Process = $process; Out = $out; Err = $err; Started = (Get-Epoch) }
}

function Complete-Simulator {
    param($Run)
    $Run.Process.WaitForExit()
    $ended = Get-Epoch
    $lines = @(Get-Content -LiteralPath $Run.Out)
    $errors = @(Get-Content -LiteralPath $Run.Err)
    Remove-Item -LiteralPath $Run.Out, $Run.Err -Force
    $result = [ordered]@{ Expected = -1; Accepted = -1; Failed = -1; Started = $Run.Started; Ended = $ended }
    foreach ($line in $lines) {
        if ($line -match '^(Expected|Accepted|Failed) pings:\s+(\d+)') {
            $result[$Matches[1]] = [long]$Matches[2]
        }
    }
    if ($result.Accepted -lt 0) {
        $errors | ForEach-Object { Write-Host "  simulator: $_" }
        throw 'The simulator did not report its results.'
    }
    foreach ($line in $lines) {
        if ($line -match '^(Expected pings|Accepted pings|Failed pings|Elapsed):') {
            Write-Host "  simulator: $line"
        }
    }
    foreach ($line in $errors) {
        if ($line -match '^Example failure') {
            Write-Host "  simulator: $line"
        }
    }
    return [pscustomobject]$result
}

# Waits until the writer has stored everything (the Citus row count stops changing),
# then gives Spark time to finish its last batch.
function Wait-PipelinesIdle {
    $previous = -1
    for ($i = 0; $i -lt 60; $i++) {
        $count = [long](@(Invoke-Citus 'SELECT count(*) FROM pings;')[0])
        if ($count -eq $previous) {
            break
        }
        $previous = $count
        Start-Sleep -Seconds 5
    }
    Write-Step "Citus holds $previous pings; waiting 45 s for Spark's last batch"
    Start-Sleep -Seconds 45
}

# Full UTC minutes inside the simulator run (the first and last minutes are partial).
function Get-FullMinutes {
    param($Sim)
    $first = [long]([math]::Ceiling($Sim.Started / 60.0) * 60)
    $last = [long]([math]::Floor($Sim.Ended / 60.0) * 60) - 60
    $minutes = @()
    for ($m = $first; $m -le $last; $m += 60) {
        $minutes += $m
    }
    return , $minutes
}

# The pings Citus stored for these minutes, written to a temporary file (outside the
# repository) for streaming_check.py: vehicle, sequence, latitude, longitude, speed,
# recorded_at in microseconds.
function Export-CitusRows {
    param([long[]]$Minutes, [string]$VehicleId = '')
    $from = $Minutes[0]
    $to = $Minutes[-1] + 60
    $vehicleFilter = ''
    if ($VehicleId) {
        $vehicleFilter = " AND vehicle_id = '$VehicleId'"
    }
    $sql = "SELECT concat_ws(E'\t', vehicle_id, sequence_number, latitude, longitude, speed_kmh, " +
        "(extract(epoch FROM recorded_at) * 1000000)::bigint) FROM pings " +
        "WHERE recorded_at >= to_timestamp($from) AND recorded_at < to_timestamp($to)$vehicleFilter;"
    $rows = Invoke-Citus $sql
    $file = Join-Path $env:TEMP ('geopulse-citus-rows-' + [guid]::NewGuid().ToString('N') + '.tsv')
    [IO.File]::WriteAllLines($file, [string[]]$rows)
    return $file
}

# Number of Redis keys (cells with statistics) per minute, read inside the Redis pod.
function Export-RedisKeyCounts {
    param([long[]]$Minutes)
    $lines = @()
    foreach ($m in $Minutes) {
        $keys = Invoke-Quiet 'redis-cli' {
            & kubectl -n $namespace exec $redisPod -- redis-cli --scan --pattern "geopulse:stats:${m}:*"
        }
        $lines += "$m`t$(@($keys | Where-Object { $_ }).Count)"
    }
    $file = Join-Path $env:TEMP ('geopulse-redis-keys-' + [guid]::NewGuid().ToString('N') + '.tsv')
    [IO.File]::WriteAllLines($file, [string[]]$lines)
    return $file
}

function Invoke-Compare {
    param([string]$Alb, [long[]]$Minutes)
    $rowsFile = Export-CitusRows $Minutes
    $keysFile = Export-RedisKeyCounts $Minutes
    try {
        $output = @(& $python $checker compare --rows $rowsFile --alb $Alb `
                --minutes ($Minutes -join ',') --redis-keys $keysFile)
        $code = $LASTEXITCODE
    } finally {
        Remove-Item -LiteralPath $rowsFile, $keysFile -Force -ErrorAction SilentlyContinue
    }
    $output | ForEach-Object { Write-Host $_ }
    $summary = $output | Where-Object { $_ -like 'RESULT:*' } | Select-Object -Last 1
    $http502 = 0
    if ("$summary" -match 'http_502=(\d+)') {
        $http502 = [int]$Matches[1]
    }
    return [pscustomobject]@{ Passed = ($code -eq 0); Http502 = $http502 }
}

# The ALB's own count of 502 responses it returned, from CloudWatch (published per
# minute, usually within a minute or two; a minute with none has no data point).
function Get-Alb502Count {
    param([string]$Alb, [long]$From, [long]$To)
    $arn = & aws elbv2 describe-load-balancers --region $Region `
        --query "LoadBalancers[?DNSName=='$Alb'].LoadBalancerArn | [0]" --output text
    if ($LASTEXITCODE -ne 0 -or $arn -notlike 'arn:*') {
        throw 'Could not find the ALB in AWS.'
    }
    $dimension = $arn.Substring($arn.IndexOf(':loadbalancer/') + 14)
    $start = [DateTimeOffset]::FromUnixTimeSeconds($From - 60).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ssZ')
    $end = [DateTimeOffset]::FromUnixTimeSeconds($To + 120).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ssZ')
    $sum = 0
    foreach ($metric in @('HTTPCode_ELB_502_Count')) {
        $values = & aws cloudwatch get-metric-statistics --region $Region --namespace AWS/ApplicationELB `
            --metric-name $metric --dimensions "Name=LoadBalancer,Value=$dimension" `
            --start-time $start --end-time $end --period 60 --statistics Sum `
            --query 'Datapoints[].Sum' --output text
        if ($LASTEXITCODE -ne 0) {
            throw 'Could not read the ALB metrics from CloudWatch.'
        }
        foreach ($v in ("$values" -split '\s+')) {
            if ($v -match '^[0-9.]+$') {
                $sum += [double]$v
            }
        }
    }
    return [int]$sum
}

# This session's checkpoint on S3, from Terraform.
function Get-Checkpoint {
    Push-Location $terraformDir
    try {
        $bucket = & terraform output -raw data_bucket_name
        $prefix = & terraform output -raw spark_checkpoint_prefix
        if ($LASTEXITCODE -ne 0 -or -not $bucket -or -not $prefix) {
            throw 'Could not read the Spark checkpoint location from Terraform.'
        }
    } finally {
        Pop-Location
    }
    return [pscustomobject]@{ Bucket = $bucket; Prefix = $prefix }
}

# A timestamp from kubectl or the AWS CLI, as UTC.
function ConvertTo-Utc {
    param($Value)
    if ($Value -is [datetime]) {
        return $Value.ToUniversalTime()
    }
    return [datetimeoffset]::Parse("$Value", [Globalization.CultureInfo]::InvariantCulture).UtcDateTime
}

# Batches Spark has finished (commits/<n>) in the checkpoint, oldest first, each with
# the time S3 stored its commit file.
function Get-CommittedBatches {
    param($Checkpoint)
    $lines = & aws s3api list-objects-v2 --region $Region --bucket $Checkpoint.Bucket `
        --prefix "$($Checkpoint.Prefix)/commits/" --query 'Contents[].[Key,LastModified]' --output text
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not list the checkpoint on S3.'
    }
    $batches = @()
    foreach ($line in @($lines)) {
        $fields = "$line" -split '\s+'
        if ($fields.Count -ge 2 -and $fields[0] -match '/commits/(\d+)$') {
            $batches += [pscustomobject]@{ Id = [long]$Matches[1]; Time = ConvertTo-Utc $fields[1] }
        }
    }
    return , @($batches | Sort-Object Id)
}

# When the checkpoint's metadata file (the query's ID) was written. Spark writes it once,
# when a query starts with an empty checkpoint, and never rewrites or deletes it: the
# time is unchanged after a restart if the job continued the checkpoint, new if it had
# started over. (offsets/0 cannot serve: Spark keeps only the last 100 batches' files.)
function Get-QueryMetadataTime {
    param($Checkpoint)
    $time = & aws s3api head-object --region $Region --bucket $Checkpoint.Bucket `
        --key "$($Checkpoint.Prefix)/metadata" --query LastModified --output text
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the metadata file in the checkpoint.'
    }
    return "$time"
}

function Get-SparkPods {
    $json = (& kubectl -n $namespace get pods -l "sparkoperator.k8s.io/app-name=$sparkApp" -o json) -join "`n"
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not list the Spark pods.'
    }
    $driver = '-'
    $driverCreated = $null
    $executors = 0
    foreach ($pod in ($json | ConvertFrom-Json).items) {
        $role = $pod.metadata.labels.'spark-role'
        $ready = @($pod.status.containerStatuses | Where-Object { $_.ready }).Count -gt 0
        if ($role -eq 'driver') {
            $driver = $pod.status.phase
            if ($pod.metadata.deletionTimestamp) {
                $driver = 'Terminating'
            } elseif ($pod.metadata.creationTimestamp) {
                $driverCreated = ConvertTo-Utc $pod.metadata.creationTimestamp
            }
        } elseif ($role -eq 'executor' -and $ready -and -not $pod.metadata.deletionTimestamp) {
            $executors++
        }
    }
    return [pscustomobject]@{ Driver = $driver; DriverCreated = $driverCreated; Executors = $executors }
}

# ---------------------------------------------------------------- tests

Write-Host "Test $Test, $(Get-Now) UTC"
switch ($Test) {
    'S3Access' {
        & (Join-Path $PSScriptRoot 'spark-s3-check.ps1') -Region $Region -ClusterName $ClusterName
        Write-Host 'PASS: Pod Identity credentials reach this session''s checkpoint prefix, and only that prefix.'
    }

    'LiveStats' {
        Assert-SparkRunning
        $alb = Get-AlbHost
        Write-Step "Simulator: $Vehicles vehicles x $Duration s through the ALB"
        $sim = Complete-Simulator (Start-Simulator $alb)
        Wait-PipelinesIdle
        $minutes = Get-FullMinutes $sim
        if ($minutes.Count -lt 2) {
            throw 'The run covered fewer than 2 full minutes; use a longer -Duration.'
        }
        Write-Step "Comparing $($minutes.Count) full minutes ($(Get-MinuteLabel $minutes[0]) to $(Get-MinuteLabel $minutes[-1]) UTC): Spark (API) vs Citus"
        $result = Invoke-Compare $alb $minutes

        # Test d: 502s while the new keep-alive setting is in place.
        Write-Step 'HTTP 502 responses during the test (keep-alive check)'
        $alb502 = Get-Alb502Count $alb $sim.Started (Get-Epoch)
        Write-Host "Simulator pings that failed (any reason)   : $($sim.Failed)"
        Write-Host "Statistics requests answered with 502      : $($result.Http502)"
        Write-Host "502s the ALB returned (CloudWatch)         : $alb502"
        Write-Host 'Note: zero 502s in one run does not prove the cause on its own; Stage 4 saw one in 36,000 requests.'
        if (-not $result.Passed) {
            throw 'Spark''s statistics differ from Citus (see above).'
        }
        Write-Host 'PASS: every cell and minute matches Citus.'
    }

    'DriverRestart' {
        Assert-SparkRunning
        $alb = Get-AlbHost
        $checkpoint = Get-Checkpoint
        Write-Step "Simulator: $Vehicles vehicles x $Duration s through the ALB"
        $run = Start-Simulator $alb
        Start-Sleep -Seconds 90

        $before = Get-CommittedBatches $checkpoint
        $metadataBefore = Get-QueryMetadataTime $checkpoint
        $driverPod = & kubectl -n $namespace get sparkapplication $sparkApp -o 'jsonpath={.status.driverInfo.podName}'
        $attemptsBefore = [int](& kubectl -n $namespace get sparkapplication $sparkApp -o 'jsonpath={.status.executionAttempts}')
        Write-Step "Checkpoint: batches $($before[0].Id) to $($before[-1].Id) finished; deleting the driver pod (attempt $attemptsBefore)"
        $deleted = (Get-Date).ToUniversalTime()
        & kubectl -n $namespace delete pod $driverPod --wait=false | Out-Null
        if ($LASTEXITCODE -ne 0) {
            throw 'Failed to delete the driver pod.'
        }

        # Done only when the operator has made a new attempt, the new driver pod exists,
        # and a batch has finished after that pod was created. (The old driver can still
        # finish a batch while it shuts down; that one must not count.)
        '{0,-9} {1,6}  {2,-13} {3,7}  {4,-12} {5,9}  {6}' -f 'TIME', 'AFTER', 'APP STATE', 'ATTEMPT', 'DRIVER', 'EXECUTORS', 'LAST FINISHED BATCH' | Write-Host
        $firstNew = $null
        $newDriverCreated = $null
        while (-not $firstNew) {
            $elapsed = [int]((Get-Date).ToUniversalTime() - $deleted).TotalSeconds
            $state = Get-SparkState
            $attempts = [int](& kubectl -n $namespace get sparkapplication $sparkApp -o 'jsonpath={.status.executionAttempts}')
            $pods = Get-SparkPods
            $batches = Get-CommittedBatches $checkpoint
            '{0,-9} {1,5}s  {2,-13} {3,7}  {4,-12} {5,9}  {6}' -f (Get-Now), $elapsed, $state, $attempts, $pods.Driver, $pods.Executors, $batches[-1].Id | Write-Host
            if ($pods.DriverCreated -and $pods.DriverCreated -gt $deleted -and $attempts -gt $attemptsBefore) {
                $newDriverCreated = $pods.DriverCreated
                if ($state -eq 'RUNNING') {
                    $firstNew = @($batches | Where-Object { $_.Time -gt $newDriverCreated })[0]
                }
            }
            if ($firstNew) {
                break
            } elseif ($elapsed -gt 600) {
                throw 'No batch from a new driver 10 minutes after the driver was deleted.'
            }
            Start-Sleep -Seconds 5
        }
        $after = Get-CommittedBatches $checkpoint
        $lastOld = @($after | Where-Object { $_.Time -le $newDriverCreated })[-1]
        $metadataAfter = Get-QueryMetadataTime $checkpoint
        $attemptsAfter = [int](& kubectl -n $namespace get sparkapplication $sparkApp -o 'jsonpath={.status.executionAttempts}')

        $sim = Complete-Simulator $run
        Wait-PipelinesIdle
        Write-Host ''
        Write-Host "Execution attempts (Spark Operator)        : $attemptsBefore before, $attemptsAfter after"
        Write-Host "Last batch finished by the old driver      : $($lastOld.Id)"
        Write-Host "First batch finished by the new driver     : $($firstNew.Id) (a fresh start would begin again at 0)"
        Write-Host "Checkpoint metadata written (before/after) : $metadataBefore / $metadataAfter"
        Write-Host ("New driver pod created after the deletion  : {0:N0} s" -f ($newDriverCreated - $deleted).TotalSeconds)
        Write-Host ("First new batch stored on S3 after         : {0:N0} s" -f ($firstNew.Time - $deleted).TotalSeconds)
        $continued = ($metadataBefore -eq $metadataAfter) -and ($attemptsAfter -gt $attemptsBefore) -and
            ($firstNew.Id -eq $lastOld.Id + 1)

        $minutes = Get-FullMinutes $sim
        Write-Step "Comparing $($minutes.Count) full minutes ($(Get-MinuteLabel $minutes[0]) to $(Get-MinuteLabel $minutes[-1]) UTC), restart included: Spark (API) vs Citus"
        $result = Invoke-Compare $alb $minutes
        if (-not $continued) {
            throw 'The job did not continue from its checkpoint.'
        }
        if (-not $result.Passed) {
            throw 'Spark''s statistics differ from Citus after the restart (see above).'
        }
        Write-Host 'PASS: the job continued from its S3 checkpoint, and every minute still matches Citus (nothing counted twice).'
    }

    'LateData' {
        Assert-SparkRunning
        $alb = Get-AlbHost
        Write-Step "Simulator: $Vehicles vehicles x $Duration s through the ALB (keeps the watermark moving)"
        $run = Start-Simulator $alb
        Start-Sleep -Seconds 90
        $vehicle = 'late-check-' + (Get-Date).ToUniversalTime().ToString('HHmmss')
        $pingsFile = Join-Path $env:TEMP ('geopulse-late-' + [guid]::NewGuid().ToString('N') + '.json')
        Write-Step "Sending two pings for $vehicle (outside the simulator's area, so alone in its cell)"
        & $python $checker send-late --alb $alb --vehicle $vehicle --out $pingsFile
        if ($LASTEXITCODE -ne 0) {
            throw 'The API did not accept both test pings.'
        }
        $sim = Complete-Simulator $run
        Wait-PipelinesIdle

        $pings = Get-Content -LiteralPath $pingsFile -Raw | ConvertFrom-Json
        $minutes = @($pings | ForEach-Object { [long]$_.minute } | Sort-Object)
        $rowsFile = Export-CitusRows $minutes $vehicle
        try {
            Write-Step 'What Citus and Spark hold for the two pings'
            & $python $checker check-late --alb $alb --pings $pingsFile --rows $rowsFile
            $code = $LASTEXITCODE
        } finally {
            Remove-Item -LiteralPath $rowsFile, $pingsFile -Force -ErrorAction SilentlyContinue
        }
        Write-Host ''
        Write-Host 'Why: Spark keeps a watermark 1 minute behind the newest ping time it has seen. The'
        Write-Host '3-minute-old ping was older than that when it arrived, so Spark dropped it; the'
        Write-Host '20-second-old one was newer and was counted. Citus stores every ping.'
        if ($code -ne 0) {
            throw 'Late data did not behave as expected (see above).'
        }
        Write-Host 'PASS: the on-time ping was counted, the late one was dropped by Spark and kept by Citus.'
    }
}
