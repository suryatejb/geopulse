<#
Data lake tests for GeoPulse on EKS (Stage 6). Run one test at a time, after deploy.ps1:

  Permissions  The lake permission check that deploy.ps1 runs first, again for the
               record: allowed in this session's lake prefix, archiver checkpoint and
               Glue database; refused everywhere else (streaming/lake_check.py).
  Archive      (test a) Simulator traffic through the ALB; during it, the archiver's
               driver pod is deleted. Then every ping Citus stored is looked up in the
               lake: none may be lost, none stored twice (the same Kafka message twice),
               none extra. Also shows the restart: a new driver, the same streaming
               query, the epochs (batch numbers) continuing with no epoch committed
               twice.
  Backfill     (test b) The backfill job (10,000 synthetic pings over the 7 days before
               today) run twice with the same run ID: 10,000 rows after each run.
  LiveVsBatch  (test c) Simulator traffic; part-way through, late pings (recorded about
               two minutes earlier) for new vehicles go into the busiest cells, plus one
               on-time ping. Then the batch job, and for every H3 cell and full minute:
               live (Redis) vs batch (lake) vs the same rule recomputed from Citus.
               Every difference between live and batch must be explained by late pings.
  Airflow      (test d) Triggers the geopulse_nightly_batch DAG by hand (one day: today)
               and follows its run: the batch SparkApplication, then snapshot expiry.
  Expiry       (test e) The maintenance job on its own: Iceberg snapshots per table
               before and after (older than 10 minutes, keep the newest 5), rows unchanged.

Nothing here prints a password, a Secret, the bucket name or the ALB address. Citus is
read through psql in the coordinator pod, Redis through redis-cli in its pod, the lake
through streaming/lake_query.py in the lake-query pod (Pod Identity). The lake jobs use
the same SparkApplication files as Airflow (lake/jobs), with the {{ ... }} values
filled in here.

Run deploy.ps1 and remove.ps1 the usual way (cmd /c, output to a file); these tests can
be run directly. Example: .\infra\kubernetes\eks\lake-tests.ps1 -Test Archive
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('Permissions', 'Archive', 'Backfill', 'LiveVsBatch', 'Airflow', 'Expiry')]
    [string]$Test,
    [int]$Vehicles = 0,
    [int]$Duration = 0,
    [string]$Region = 'us-east-1',
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$python = Join-Path $repoRoot '.venv\Scripts\python.exe'
$checker = Join-Path $PSScriptRoot 'lake_compare.py'
$namespace = 'geopulse'
$archiver = 'geopulse-lake-archiver'
$queryPod = 'geopulse-lake-query'
$redisPod = 'geopulse-phase3-redis-0'
$dagId = 'geopulse_nightly_batch'

# (vehicles, seconds) per test. 50 vehicles send about 50 pings a second.
$defaults = @{
    Archive     = @(50, 360)   # the driver is deleted after 120 s
    LiveVsBatch = @(50, 360)   # late pings after 200 s
}
if ($defaults.ContainsKey($Test)) {
    if ($Vehicles -le 0) { $Vehicles = $defaults[$Test][0] }
    if ($Duration -le 0) { $Duration = $defaults[$Test][1] }
}

$context = & kubectl config current-context
if ($LASTEXITCODE -ne 0 -or $context -notlike "*:cluster/$ClusterName") {
    throw "kubectl must point at the EKS cluster '$ClusterName'."
}
if (-not (Test-Path -LiteralPath $python)) {
    throw "The project virtual environment is missing: $python"
}

# ---------------------------------------------------------------- helpers

function Get-Now { return (Get-Date).ToUniversalTime().ToString('HH:mm:ss') }
function Get-Epoch { return [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() }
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

# Like Invoke-Quiet, but a non-zero exit code is not an error (for lookups that may find
# nothing, such as a pod that is being replaced).
function Invoke-Lenient {
    param([scriptblock]$Command)
    $ErrorActionPreference = 'Continue'
    return @(& $Command 2>$null)
}

function Invoke-Citus {
    param([string]$Sql)
    return Invoke-Quiet 'psql' {
        $Sql | & kubectl -n $namespace exec -i statefulset/geopulse-citus-coordinator -- `
            psql -U geopulse -d geopulse -At -v ON_ERROR_STOP=1
    }
}

# A read-only lake query in the lake-query pod (Spark local mode, about 15 s each).
function Invoke-Lake {
    param([string[]]$Arguments)
    return Invoke-Quiet "lake query ($($Arguments[0]))" {
        & kubectl -n $namespace exec $queryPod -- python -m streaming.lake_query @Arguments
    }
}

function Get-AlbHost {
    $alb = & kubectl -n $namespace get ingress geopulse-api -o 'jsonpath={.status.loadBalancer.ingress[0].hostname}'
    if ($LASTEXITCODE -ne 0 -or -not $alb) {
        throw 'The ALB address is not available yet.'
    }
    return $alb
}

function Get-AppState {
    param([string]$Name)
    $state = Invoke-Lenient { & kubectl -n $namespace get sparkapplication $Name -o 'jsonpath={.status.applicationState.state}' }
    return "$($state -join '')"
}

function Assert-ArchiverRunning {
    $state = Get-AppState $archiver
    if ($state -ne 'RUNNING') {
        throw "The archiver is '$state', not RUNNING. Check: kubectl -n $namespace describe sparkapplication $archiver"
    }
}

function New-TempFile {
    param([string]$Kind)
    return Join-Path $env:TEMP ("geopulse-$Kind-" + [guid]::NewGuid().ToString('N') + '.tsv')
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
    Remove-Item -LiteralPath $Run.Out, $Run.Err -Force
    foreach ($line in $lines) {
        if ($line -match '^(Expected pings|Accepted pings|Failed pings|Elapsed):') {
            Write-Host "  simulator: $line"
        }
    }
    if (-not ($lines -match '^Accepted pings:')) {
        throw 'The simulator did not report its results.'
    }
    return [pscustomobject]@{ Started = $Run.Started; Ended = $ended }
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

function Get-CitusCount {
    return [long](@(Invoke-Citus 'SELECT count(*) FROM pings;')[0])
}

# Archived Kafka pings in the lake (rows from the pings topic).
function Get-LakePingCount {
    $rows = Invoke-Lake @('summary')
    foreach ($line in $rows) {
        $parts = "$line" -split "`t"
        if ($parts.Count -eq 2 -and $parts[0] -eq 'pings') {
            return [long]$parts[1]
        }
    }
    return [long]0
}

# Waits until the writer has stored everything (Citus stops changing), then until the
# archiver has caught up: it commits once a minute, so the lake must hold at least as
# many pings as Citus and not change over one more commit.
function Wait-LakeCaughtUp {
    $previous = -1
    for ($i = 0; $i -lt 60; $i++) {
        $citus = Get-CitusCount
        if ($citus -eq $previous) { break }
        $previous = $citus
        Start-Sleep -Seconds 5
    }
    Write-Step "Citus holds $citus pings; waiting for the archiver (it commits once a minute)"
    $lake = -1
    for ($i = 0; $i -lt 8; $i++) {
        Start-Sleep -Seconds 40
        $now = Get-LakePingCount
        Write-Step "  the lake holds $now pings"
        if (($now -ge $citus) -and ($now -eq $lake)) {
            return
        }
        $lake = $now
    }
    throw "The archiver did not catch up: the lake holds $lake pings, Citus $citus."
}

# The image and lake settings of the running archiver (so the jobs use exactly the same),
# never printed: they contain the account ID and the bucket name.
function Get-LakeSettings {
    $json = (& kubectl -n $namespace get sparkapplication $archiver -o json) -join "`n"
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the archiver SparkApplication. Was deploy.ps1 run?'
    }
    $app = $json | ConvertFrom-Json
    $vars = @{}
    foreach ($item in $app.spec.driver.env) { $vars[$item.name] = $item.value }
    return [pscustomobject]@{
        Image     = $app.spec.image
        Warehouse = $vars['ICEBERG_WAREHOUSE']
        Database  = $vars['LAKE_NAMESPACE']
    }
}

# Starts a lake job from its file in lake/jobs (the same file Airflow uses), filling in
# the deploy-time placeholders and the {{ ... }} values, and waits for it to finish.
function Invoke-LakeJob {
    param([string]$File, [string]$Name, [hashtable]$Values, [int]$TimeoutSeconds = 900)
    $settings = Get-LakeSettings
    $yaml = [IO.File]::ReadAllText((Join-Path $PSScriptRoot "lake\jobs\$File"))
    $yaml = $yaml.Replace('__ECR_REGISTRY__/geopulse-spark:__SPARK_IMAGE_TAG__', $settings.Image)
    $yaml = $yaml.Replace('__LAKE_WAREHOUSE__', $settings.Warehouse)
    $yaml = $yaml.Replace('__LAKE_DATABASE__', $settings.Database)
    foreach ($key in $Values.Keys) {
        $yaml = $yaml.Replace("{{ $key }}", [string]$Values[$key])
    }
    $yaml = [regex]::Replace($yaml, '(?m)^  name: geopulse-lake-[a-z]+$', "  name: $Name")
    if ($yaml -match '\{\{' -or $yaml -cmatch '(?<![A-Za-z0-9])__[A-Z][A-Z_]*__(?![A-Za-z0-9])') {
        throw "A value in lake/jobs/$File was not filled in."
    }
    $null = Invoke-Lenient { & kubectl -n $namespace delete sparkapplication $Name --ignore-not-found --wait=true }
    $yaml | & kubectl apply -f - | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to start $Name."
    }
    $started = Get-Epoch
    Write-Step "Started SparkApplication $Name; waiting for it to finish"
    $state = ''
    $last = ''
    while ((Get-Epoch) - $started -lt $TimeoutSeconds) {
        $state = Get-AppState $Name
        if ($state -and $state -ne $last) {
            Write-Step "  $Name`: $state"
            $last = $state
        }
        if ($state -in @('COMPLETED', 'FAILED', 'SUBMISSION_FAILED')) { break }
        Start-Sleep -Seconds 10
    }
    $log = Invoke-Quiet 'kubectl logs' { & kubectl -n $namespace logs "$Name-driver" }
    $seconds = (Get-Epoch) - $started
    if ($state -ne 'COMPLETED') {
        $log | Select-Object -Last 30 | ForEach-Object { Write-Host "  $_" }
        throw "$Name ended as '$state' after $seconds s."
    }
    Write-Step "$Name completed in $seconds s"
    & kubectl -n $namespace delete sparkapplication $Name --wait=true | Out-Null
    return , @($log)
}

# The live statistics for the given minutes, read inside the Redis pod by one Lua script
# (minute, cell, vehicle_count, speed_sum per line), written to a temporary file.
function Export-RedisStats {
    param([long[]]$Minutes)
    $lua = @'
local out = {}
for _, minute in ipairs(ARGV) do
  local prefix = 'geopulse:stats:' .. minute .. ':'
  for _, key in ipairs(redis.call('KEYS', prefix .. '*')) do
    local v = redis.call('HMGET', key, 'vehicle_count', 'speed_sum')
    table.insert(out, minute .. '\t' .. string.sub(key, #prefix + 1) .. '\t' .. (v[1] or '0') .. '\t' .. (v[2] or '0'))
  end
end
return out
'@
    # The script travels base64-encoded in the command line, not on standard input: in a
    # long test run, input piped to kubectl exec arrived empty (0 rows, exit code 0).
    # No double quotes in arguments either: Windows PowerShell 5.1 does not pass them
    # through to native programs intact. Base64 text and the minutes are plain words.
    $encoded = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($lua -replace "`r", '')))
    $arguments = @('sh', '-c', ('echo ' + $encoded + ' | base64 -d > /tmp/geopulse-stats.lua && redis-cli --raw --eval /tmp/geopulse-stats.lua , $@'), 'sh') +
        ($Minutes | ForEach-Object { "$_" })
    $rows = @(Invoke-Quiet 'redis-cli' { & kubectl -n $namespace exec $redisPod -- @arguments })
    $statsRows = @($rows | Where-Object { $_ -match "`t" })
    if ($statsRows.Count -eq 0 -and $rows.Count -gt 0) {
        Write-Step "  redis-cli returned no statistics rows; first line: $("$($rows[0])".Substring(0, [Math]::Min(120, "$($rows[0])".Length)))"
    }
    $file = New-TempFile 'redis'
    [IO.File]::WriteAllLines($file, [string[]]$statsRows)
    return $file
}

# Every ping in Citus for these minutes: vehicle, sequence, latitude, longitude, speed,
# recorded_at in microseconds.
function Export-CitusRows {
    param([long[]]$Minutes)
    $from = $Minutes[0]
    $to = $Minutes[-1] + 60
    $sql = "SELECT concat_ws(E'\t', vehicle_id, sequence_number, latitude, longitude, speed_kmh, " +
        "(extract(epoch FROM recorded_at) * 1000000)::bigint) FROM pings " +
        "WHERE recorded_at >= to_timestamp($from) AND recorded_at < to_timestamp($to);"
    $file = New-TempFile 'citus-rows'
    [IO.File]::WriteAllLines($file, [string[]](Invoke-Citus $sql))
    return $file
}

function Show-Snapshots {
    param([int]$Last = 8)
    $rows = Invoke-Lake @('snapshots', '--table', 'raw_pings', '--last', "$Last")
    $parsed = @()
    foreach ($line in $rows) {
        $p = "$line" -split "`t"
        if ($p.Count -ge 7 -and $p[0] -ne 'COMMITTED_AT') {
            $parsed += [pscustomobject]@{ Time = $p[0]; Operation = $p[2]; Rows = $p[3]; Query = $p[4]; Epoch = $p[5]; App = $p[6] }
        }
    }
    return , $parsed
}

function Invoke-Checker {
    param([string[]]$Arguments)
    $output = @(& $python $checker @Arguments)
    $code = $LASTEXITCODE
    $output | ForEach-Object { Write-Host $_ }
    return ($code -eq 0)
}

# ---------------------------------------------------------------- tests

switch ($Test) {
    'Permissions' {
        Write-Step 'Lake permission check (Glue and S3, Pod Identity)'
        $out = Invoke-Lenient { & kubectl -n $namespace exec $queryPod -- python -m streaming.lake_check }
        $out | Where-Object { $_ -match '^(Pod|Access|Catalog|Lake|Checkpoint|ALLOWED|REFUSED|RESULT)' } |
            ForEach-Object { Write-Host $_ }
        if (-not ($out -contains 'RESULT: PASS')) { throw 'FAIL: the permission check did not pass.' }
        Write-Host 'PASS: Permissions'
    }

    'Archive' {
        Assert-ArchiverRunning
        $alb = Get-AlbHost
        $oldUid = & kubectl -n $namespace get pod "$archiver-driver" -o 'jsonpath={.metadata.uid}'
        Write-Step "Starting the simulator: $Vehicles vehicles for $Duration s"
        $sim = Start-Simulator $alb
        Start-Sleep -Seconds 120
        # The running driver's own commits (at least one after 2 minutes of traffic).
        $oldApp = ((Show-Snapshots 1) | Select-Object -Last 1).App
        if (-not $oldApp) { throw 'The archiver has not committed anything after 2 minutes of traffic.' }
        Write-Step 'Deleting the archiver driver pod (as if its node failed)'
        $deletedAt = Get-Epoch
        & kubectl -n $namespace delete pod "$archiver-driver" --wait=false | Out-Null
        $newUid = ''
        for ($i = 0; $i -lt 60; $i++) {
            Start-Sleep -Seconds 5
            $uid = (Invoke-Lenient { & kubectl -n $namespace get pod "$archiver-driver" -o 'jsonpath={.metadata.uid}' }) -join ''
            $phase = (Invoke-Lenient { & kubectl -n $namespace get pod "$archiver-driver" -o 'jsonpath={.status.phase}' }) -join ''
            if ($uid -and $uid -ne $oldUid -and $phase -eq 'Running') { $newUid = $uid; break }
        }
        if (-not $newUid) { throw 'No new archiver driver started within 5 minutes.' }
        Write-Step "A new driver is running, $((Get-Epoch) - $deletedAt) s after the deletion"
        $firstNew = $null
        for ($i = 0; $i -lt 12 -and -not $firstNew; $i++) {
            Start-Sleep -Seconds 20
            $firstNew = (Show-Snapshots 4) | Where-Object { $_.App -and $_.App -ne $oldApp } | Select-Object -First 1
        }
        if (-not $firstNew) { throw 'The new driver did not commit to the lake within 4 minutes.' }
        Write-Step "The new driver's first commit: epoch $($firstNew.Epoch) at $($firstNew.Time) UTC"
        $null = Complete-Simulator $sim
        Wait-LakeCaughtUp

        $snapshots = Show-Snapshots 12
        Write-Host ''
        Write-Host 'Archiver commits around the restart (one Iceberg snapshot each):'
        Write-Host ('  {0,-9} {1,-8} {2,8} {3,6}  {4}' -f 'UTC', 'DRIVER', 'ROWS', 'EPOCH', 'STREAMING QUERY')
        $queries = @{}
        foreach ($s in $snapshots | Where-Object { $_.Query }) {
            $driver = if ($s.App -eq $oldApp) { 'old' } else { 'new' }
            $queries[$s.Query] = $true
            Write-Host ('  {0,-9} {1,-8} {2,8} {3,6}  {4}' -f $s.Time, $driver, $s.Rows, $s.Epoch, $s.Query)
        }
        $all = Show-Snapshots 400
        $epochs = @($all | Where-Object { $_.Epoch } | ForEach-Object { [long]$_.Epoch })
        $twice = @($epochs | Group-Object | Where-Object { $_.Count -gt 1 }).Count
        $oldLast = ($all | Where-Object { $_.App -eq $oldApp -and $_.Epoch } | Select-Object -Last 1).Epoch
        Write-Host "Old driver's last epoch: $oldLast; new driver's first: $($firstNew.Epoch); streaming queries: $($queries.Count); epochs committed twice: $twice"

        Write-Step 'Comparing every ping in Citus with the lake'
        $citusFile = New-TempFile 'citus-keys'
        $lakeFile = New-TempFile 'lake-keys'
        try {
            [IO.File]::WriteAllLines($citusFile, [string[]](Invoke-Citus "SELECT vehicle_id || E'\t' || sequence_number FROM pings;"))
            [IO.File]::WriteAllLines($lakeFile, [string[]](Invoke-Lake @('pings')))
            $ok = Invoke-Checker @('archive', '--citus', $citusFile, '--lake', $lakeFile)
        } finally {
            Remove-Item -LiteralPath $citusFile, $lakeFile -Force -ErrorAction SilentlyContinue
        }
        $continued = ($queries.Count -eq 1) -and ($twice -eq 0) -and ([long]$firstNew.Epoch -le [long]$oldLast + 1)
        if (-not $continued) { throw 'FAIL: the archiver did not continue its streaming query cleanly.' }
        if (-not $ok) { throw 'FAIL: Archive' }
        Write-Host 'PASS: Archive (nothing lost, nothing stored twice, the restarted driver continued the same query)'
    }

    'Backfill' {
        $runId = 'eks-' + (Get-Date).ToUniversalTime().ToString('yyyyMMdd')
        $endDate = (Get-Date).ToUniversalTime().Date.AddDays(-1).ToString('yyyy-MM-dd')
        $results = @()
        foreach ($attempt in 1, 2) {
            Write-Step "Backfill run $attempt (run ID $runId, 10,000 pings, 7 days ending $endDate)"
            $log = Invoke-LakeJob 'backfill.yaml' 'geopulse-lake-backfill' @{ run_id = $runId; end_date = $endDate }
            $log | Where-Object { $_ -match '^Backfill merged' } | ForEach-Object { Write-Host "  driver: $_" }
            $counts = Invoke-Lake @('backfill', '--run-id', $runId)
            $counts | ForEach-Object { Write-Host "  $_" }
            $values = "$($counts[-1])" -split "`t"
            $results += [long]$values[0]
            if ([long]$values[1] -ne [long]$values[0]) { throw 'FAIL: some backfill offsets are stored twice.' }
        }
        Write-Host 'raw_pings snapshots (newest last):'
        (Show-Snapshots 4) | ForEach-Object { Write-Host ('  {0,-9} {1,-10} {2,8} rows added' -f $_.Time, $_.Operation, $_.Rows) }
        if ($results[0] -ne 10000 -or $results[1] -ne 10000) {
            throw "FAIL: Backfill (rows after run 1: $($results[0]), after run 2: $($results[1]); expected 10000 both times)"
        }
        Write-Host 'PASS: Backfill (10,000 rows after the first run, still 10,000 after the second)'
    }

    'LiveVsBatch' {
        Assert-ArchiverRunning
        $alb = Get-AlbHost
        Write-Step "Starting the simulator: $Vehicles vehicles for $Duration s"
        $sim = Start-Simulator $alb
        Start-Sleep -Seconds 200
        # The minute two minutes back: closed in the live job (its watermark is about a
        # minute behind), and inside the simulator run.
        $lateMinute = [long]([math]::Floor((Get-Epoch) / 60.0) * 60) - 120
        Write-Step "Sending late pings for minute $(Get-MinuteLabel $lateMinute) into its busiest cells"
        $targets = New-TempFile 'late-targets'
        try {
            # Up to 4 tries, 15 s apart; each failed try says what it found.
            $picked = @()
            for ($attempt = 1; $attempt -le 4 -and $picked.Count -eq 0; $attempt++) {
                if ($attempt -gt 1) { Start-Sleep -Seconds 15 }
                $redisFile = Export-RedisStats @($lateMinute)
                $redisRows = @([IO.File]::ReadAllLines($redisFile)).Count
                $picked = @(& $python $checker late-targets --redis $redisFile --minute $lateMinute --cells 3)
                $pickCode = $LASTEXITCODE
                Remove-Item -LiteralPath $redisFile -Force -ErrorAction SilentlyContinue
                if ($pickCode -ne 0) { $picked = @() }
                if ($picked.Count -eq 0) {
                    Write-Step "  try $($attempt): $redisRows Redis rows for minute $(Get-MinuteLabel $lateMinute), late-targets exit code $pickCode"
                }
            }
            if ($picked.Count -eq 0) { throw 'No busy cells found for the late pings.' }
            [IO.File]::WriteAllLines($targets, [string[]]$picked)
            $prefix = 'stage6-' + (Get-Date).ToUniversalTime().ToString('HHmm')
            $sent = @(& $python $checker send-late --alb $alb --targets $targets --minute $lateMinute --prefix $prefix)
            $sentOk = ($LASTEXITCODE -eq 0)
            $sent | ForEach-Object { Write-Host "  $_" }
            if (-not $sentOk) { throw 'The late pings were not all accepted.' }
        } finally {
            Remove-Item -LiteralPath $targets -Force -ErrorAction SilentlyContinue
        }
        $run = Complete-Simulator $sim
        Write-Step "Waiting 45 s for the live job's last batch"
        Start-Sleep -Seconds 45
        Wait-LakeCaughtUp
        $minutes = Get-FullMinutes $run
        $firstDay = [DateTimeOffset]::FromUnixTimeSeconds($minutes[0]).UtcDateTime.Date
        $lastDay = [DateTimeOffset]::FromUnixTimeSeconds($minutes[-1]).UtcDateTime.Date
        $days = [int]($lastDay - $firstDay).TotalDays + 1
        Write-Step "Running the batch job over $days day(s) ending $($lastDay.ToString('yyyy-MM-dd'))"
        $log = Invoke-LakeJob 'batch.yaml' 'geopulse-lake-batch' @{
            'params.days'                      = $days
            'params.busiest_limit'             = 10
            'report_end_date(params, dag_run)' = $lastDay.ToString('yyyy-MM-dd')
        }
        $log | Where-Object { $_ -match '^Batch report written' } | ForEach-Object { Write-Host "  driver: $_" }
        Write-Step "Comparing live, batch and Citus for minutes $(Get-MinuteLabel $minutes[0])-$(Get-MinuteLabel $minutes[-1]) UTC"
        $citusFile = Export-CitusRows $minutes
        $redisFile = Export-RedisStats $minutes
        $lakeFile = New-TempFile 'lake-cells'
        try {
            [IO.File]::WriteAllLines($lakeFile, [string[]](Invoke-Lake @('cell-minutes', '--from-minute', "$($minutes[0])", '--to-minute', "$($minutes[-1])")))
            $ok = Invoke-Checker @('cells', '--citus', $citusFile, '--redis', $redisFile, '--lake', $lakeFile,
                '--minutes', ($minutes -join ','))
        } finally {
            Remove-Item -LiteralPath $citusFile, $redisFile, $lakeFile -Force -ErrorAction SilentlyContinue
        }
        if (-not $ok) { throw 'FAIL: LiveVsBatch' }
        Write-Host 'PASS: LiveVsBatch (batch = Citus everywhere; live = batch except where late pings explain it)'
    }

    'Airflow' {
        $today = (Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')
        # Compact JSON (no spaces), passed base64-encoded: Windows PowerShell 5.1 mangles
        # double quotes in native arguments, and input piped to kubectl exec sometimes
        # arrived empty during a test run.
        $conf = '{"days":1,"end_date":"' + $today + '","older_than_minutes":1440,"retain_last":10}'
        $confEncoded = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($conf))
        Write-Step "Triggering $dagId by hand: $conf"
        $out = Invoke-Quiet 'airflow dags trigger' {
            & kubectl -n airflow exec deploy/geopulse-airflow -c scheduler -- `
                bash -c 'airflow dags trigger geopulse_nightly_batch --conf $(echo $1 | base64 -d) --output json' bash $confEncoded
        }
        $runInfo = ($out | Where-Object { $_ -match '^\s*\[' }) -join '' | ConvertFrom-Json
        $runId = @($runInfo)[0].dag_run_id
        if (-not $runId) { throw 'The trigger did not return a run ID.' }
        Write-Step "DAG run $runId queued"
        $started = Get-Epoch
        $seen = @{}
        $state = ''
        while ((Get-Epoch) - $started -lt 1500) {
            Start-Sleep -Seconds 15
            $apps = Invoke-Lenient { & kubectl -n $namespace get sparkapplication -o 'custom-columns=NAME:.metadata.name,STATE:.status.applicationState.state' --no-headers }
            foreach ($line in @($apps)) {
                $p = "$line".Trim() -split '\s+'
                if ($p.Count -eq 2 -and $p[0] -like 'geopulse-lake-*' -and $p[0] -ne $archiver -and $p[1] -and $seen[$p[0]] -ne $p[1]) {
                    $seen[$p[0]] = $p[1]
                    Write-Step "  SparkApplication $($p[0]): $($p[1])"
                }
            }
            $runs = Invoke-Quiet 'airflow dags list-runs' {
                & kubectl -n airflow exec deploy/geopulse-airflow -c scheduler -- `
                    airflow dags list-runs geopulse_nightly_batch --output json
            }
            $match = (($runs | Where-Object { $_ -match '^\s*\[' }) -join '' | ConvertFrom-Json) | Where-Object { $_.run_id -eq $runId }
            if ($match -and $match.state -ne $state) {
                $state = $match.state
                Write-Step "  DAG run: $state"
            }
            if ($state -in @('success', 'failed')) { break }
        }
        $tasks = Invoke-Quiet 'airflow tasks states-for-dag-run' {
            & kubectl -n airflow exec deploy/geopulse-airflow -c scheduler -- `
                airflow tasks states-for-dag-run geopulse_nightly_batch $runId --output json
        }
        Write-Host 'Tasks:'
        (($tasks | Where-Object { $_ -match '^\s*\[' }) -join '' | ConvertFrom-Json) | ForEach-Object {
            Write-Host ('  {0,-18} {1,-8} {2} -> {3}' -f $_.task_id, $_.state, $_.start_date, $_.end_date)
        }
        Write-Host "UI page for the capture: /dags/geopulse_nightly_batch/runs/$runId"
        if ($state -ne 'success') { throw "FAIL: the DAG run ended as '$state'." }
        Write-Host "PASS: Airflow (the DAG run succeeded in $((Get-Epoch) - $started) s)"
    }

    'Expiry' {
        Write-Step 'Lake tables before expiry'
        $before = Invoke-Lake @('summary')
        $before | ForEach-Object { Write-Host "  $_" }
        $log = Invoke-LakeJob 'maintenance.yaml' 'geopulse-lake-maintenance' @{
            'params.older_than_minutes' = 10
            'params.retain_last'        = 5
        }
        $log | Where-Object { $_ -match '^(Expiring|raw_pings|batch_reports|cell_minute_stats):?' } |
            ForEach-Object { Write-Host "  driver: $_" }
        Write-Step 'Lake tables after expiry'
        $after = Invoke-Lake @('summary')
        $after | ForEach-Object { Write-Host "  $_" }
        $b = ($before | Where-Object { $_ -like "raw_pings`t*" }) -split "`t"
        $a = ($after | Where-Object { $_ -like "raw_pings`t*" }) -split "`t"
        if ($a[1] -ne $b[1]) { throw "FAIL: raw_pings rows changed ($($b[1]) -> $($a[1]))." }
        if ([long]$a[2] -gt [long]$b[2] -or [long]$a[2] -lt 5) {
            throw "FAIL: unexpected snapshot count ($($b[2]) -> $($a[2]))."
        }
        Write-Host "PASS: Expiry (raw_pings snapshots $($b[2]) -> $($a[2]), rows unchanged at $($a[1]))"
    }
}
