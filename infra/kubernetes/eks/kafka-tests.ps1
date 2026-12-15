<#
Kafka tests for GeoPulse on EKS. Run one test at a time, after deploy.ps1:

  EndToEnd      Simulator through the ALB; every accepted ping must reach Citus.
  WriterOutage  Stop the writer, send pings, watch them wait in Kafka (lag grows, the
                Citus count stays flat), restart the writer, watch the lag drain to 0.
                Then prove zero lost and zero duplicate pings.
  BrokerLoss    Low-rate traffic while one Kafka broker pod is deleted. It must come
                back on the same volume, and no ping may be lost.
  DeadLetter    Put three broken messages on the pings topic; the writer must move
                them to pings-dlq and keep going.

How "lost" is measured: the simulator records each vehicle's last sequence number in
.geopulse/simulator-sequences.sqlite3. Reading it before and after a run gives the exact
(vehicle_id, sequence_number) pairs that run sent, and Citus is queried for exactly
those pairs. Nothing is inferred from totals alone.

Lag is read with Kafka's own kafka-consumer-groups.sh inside a broker pod (started with
a 128 MiB heap so it fits beside the broker). Nothing here prints a password or Secret:
Citus is queried through psql inside the coordinator pod, which needs no password.

Example: .\infra\kubernetes\eks\kafka-tests.ps1 -Test WriterOutage
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('EndToEnd', 'WriterOutage', 'BrokerLoss', 'DeadLetter')]
    [string]$Test,
    [int]$Vehicles = 0,
    [int]$Duration = 0,
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$python = Join-Path $repoRoot '.venv\Scripts\python.exe'
$sequenceStore = Join-Path $repoRoot '.geopulse\simulator-sequences.sqlite3'
$namespace = 'geopulse'
$kafkaNamespace = 'kafka'
$bootstrap = 'geopulse-kafka-bootstrap:9092'
$group = 'geopulse-ping-writer'
$writer = 'deployment/geopulse-kafka-writer'

# Defaults per test: (vehicles, seconds). Each vehicle sends one ping per second.
$defaults = @{
    EndToEnd     = @(10, 120)
    WriterOutage = @(10, 60)
    # 10 pings per second: light traffic, but enough vehicles that the partition whose
    # leader is deleted (partition 0) is sure to receive pings.
    BrokerLoss   = @(10, 90)
    DeadLetter   = @(0, 0)
}
if ($Vehicles -le 0) { $Vehicles = $defaults[$Test][0] }
if ($Duration -le 0) { $Duration = $defaults[$Test][1] }

$context = & kubectl config current-context
if ($LASTEXITCODE -ne 0 -or $context -notlike "*:cluster/$ClusterName") {
    throw "kubectl must point at the EKS cluster '$ClusterName'."
}
if (($Test -ne 'DeadLetter') -and -not (Test-Path -LiteralPath $python)) {
    throw "The project virtual environment is missing: $python"
}

# ---------------------------------------------------------------- helpers

function Get-Now {
    return (Get-Date).ToUniversalTime().ToString('HH:mm:ss')
}

function Write-Step {
    param([string]$Text)
    Write-Host "[$(Get-Now)] $Text"
}

# Runs a native command and returns its standard output. Standard error is dropped so
# tool warnings do not clutter the output; a failure is reported by exit code instead.
# (Windows PowerShell 5.1 turns redirected stderr into errors under 'Stop', hence the
# local 'Continue'.)
function Invoke-Quiet {
    param([string]$What, [scriptblock]$Command)
    $ErrorActionPreference = 'Continue'
    $output = & $Command 2>$null
    if ($LASTEXITCODE -ne 0) {
        throw "$What failed (exit code $LASTEXITCODE)."
    }
    return @($output)
}

function Get-ReadyBrokers {
    $json = (& kubectl -n $kafkaNamespace get pods -l strimzi.io/pool-name=brokers -o json) -join "`n"
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not list the broker pods.'
    }
    $pods = ($json | ConvertFrom-Json).items
    return @($pods | Where-Object {
            $_.metadata.deletionTimestamp -eq $null -and
            @($_.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' }).Count -eq 1
        } | ForEach-Object { $_.metadata.name } | Sort-Object)
}

# Kafka command-line tool inside a broker pod. The tool's Java heap is capped at 128 MiB:
# it runs inside the broker's container and shares its 2 GiB memory limit.
function Invoke-KafkaTool {
    param([string]$Pod, [string]$Tool, [string[]]$Arguments)
    return Invoke-Quiet "$Tool in $Pod" {
        & kubectl -n $kafkaNamespace exec $Pod -c kafka -- env 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' `
            "/opt/kafka/bin/$Tool" --bootstrap-server $bootstrap @Arguments
    }
}

# Total consumer lag of the writer group on the pings topic: messages Kafka holds that
# the writer has not yet confirmed as stored in Citus.
# While the writer is stopped, kafka-consumer-groups.sh lists only partitions that have a
# committed offset. Partitions that never received a ping (the 10 vehicle IDs hash to
# only some of the 6) are then missing, so their end offsets come from
# kafka-get-offsets.sh, and everything in them counts as unread.
function Get-WriterLag {
    param([string]$Pod)
    $lines = Invoke-KafkaTool $Pod 'kafka-consumer-groups.sh' @('--describe', '--group', $group)
    $ends = @{}
    $committed = @{}
    foreach ($line in $lines) {
        $f = @(("$line".Trim()) -split '\s+')
        if ($f.Count -ge 6 -and $f[0] -eq $group -and $f[1] -eq 'pings' -and $f[2] -match '^\d+$') {
            $ends[[int]$f[2]] = [long]$f[4]
            if ($f[3] -match '^\d+$') {
                $committed[[int]$f[2]] = [long]$f[3]
            }
        }
    }
    if ($ends.Count -lt 6) {
        foreach ($line in (Invoke-KafkaTool $Pod 'kafka-get-offsets.sh' @('--topic', 'pings'))) {
            if (("$line".Trim()) -match '^pings:(\d+):(\d+)$') {
                if (-not $ends.ContainsKey([int]$Matches[1])) {
                    $ends[[int]$Matches[1]] = [long]$Matches[2]
                }
            }
        }
    }
    if ($ends.Count -ne 6) {
        throw "Expected 6 pings partitions, found $($ends.Count)."
    }
    $lag = 0
    $end = 0
    foreach ($p in $ends.Keys) {
        $end += $ends[$p]
        if ($committed.ContainsKey($p)) {
            $lag += $ends[$p] - $committed[$p]
        } else {
            # No offset committed yet for this partition: everything in it is unread.
            $lag += $ends[$p]
        }
    }
    return [pscustomobject]@{ Lag = $lag; End = $end }
}

function Invoke-Citus {
    param([string]$Sql)
    return Invoke-Quiet 'psql' {
        $Sql | & kubectl -n $namespace exec -i statefulset/geopulse-citus-coordinator -- `
            psql -U geopulse -d geopulse -At -v ON_ERROR_STOP=1
    }
}

function Get-CitusTotal {
    return [long](@(Invoke-Citus 'SELECT count(*) FROM pings;')[0])
}

function Get-WriterReplicas {
    $ready = & kubectl -n $namespace get $writer -o 'jsonpath={.status.readyReplicas}'
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the writer deployment.'
    }
    if ($ready) { return [int]$ready }
    return 0
}

# Last sequence number per simulated vehicle, from the simulator's own store.
function Get-Sequences {
    $code = "import os, sqlite3, sys; p = sys.argv[1]; " +
        "rows = sqlite3.connect(p).execute('SELECT vehicle_number, sequence_number FROM sequences').fetchall() " +
        "if os.path.exists(p) else []; print(' '.join(f'{v}:{s}' for v, s in rows))"
    $out = & $python -c $code $sequenceStore
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not read the simulator sequence store.'
    }
    $map = @{}
    foreach ($pair in ("$out".Trim() -split '\s+')) {
        if ($pair -match '^(\d+):(\d+)$') {
            $map[[int]$Matches[1]] = [long]$Matches[2]
        }
    }
    return $map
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
    return [pscustomobject]@{ Process = $process; Out = $out; Err = $err }
}

function Complete-Simulator {
    param($Run)
    $Run.Process.WaitForExit()
    $lines = @(Get-Content -LiteralPath $Run.Out)
    $errors = @(Get-Content -LiteralPath $Run.Err)
    Remove-Item -LiteralPath $Run.Out, $Run.Err -Force
    $result = [ordered]@{ Expected = -1; Accepted = -1; Failed = -1 }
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
        if ($line -match '^(Expected pings|Accepted pings|Failed pings|Elapsed|Client latency|API time|Kafka publish):') {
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

function Get-AlbHost {
    $alb = & kubectl -n $namespace get ingress geopulse-api -o 'jsonpath={.status.loadBalancer.ingress[0].hostname}'
    if ($LASTEXITCODE -ne 0 -or -not $alb) {
        throw 'The ALB address is not available yet.'
    }
    return $alb
}

function Wait-LagZero {
    param([string]$Pod, [int]$Seconds = 300, [switch]$Show)
    $started = Get-Date
    while ($true) {
        $lag = (Get-WriterLag $Pod).Lag
        $elapsed = ((Get-Date) - $started).TotalSeconds
        if ($Show) {
            Write-Row 'AFTER' (Get-WriterReplicas) $lag (Get-CitusTotal) ''
        }
        if ($lag -eq 0) {
            return $elapsed
        }
        if ($elapsed -ge $Seconds) {
            throw "Consumer lag is still $lag after $Seconds seconds."
        }
        Start-Sleep -Seconds 3
    }
}

# Exactly the pings one simulator run sent, checked in Citus.
function Test-RunInCitus {
    param($Before, $After, $Sim)
    $conditions = @()
    $allocated = 0
    for ($v = 0; $v -lt $Vehicles; $v++) {
        $lo = 0
        if ($Before.ContainsKey($v)) { $lo = $Before[$v] }
        $hi = $After[$v]
        $allocated += $hi - $lo
        $conditions += "(vehicle_id = 'vehicle-{0:D5}' AND sequence_number > {1} AND sequence_number <= {2})" -f $v, $lo, $hi
    }
    $where = $conditions -join ' OR '
    # Two statements: Citus cannot run a subquery in the SELECT list across shards.
    $rows = @(Invoke-Citus ("SELECT count(*) FROM pings WHERE $where;`n" +
            "SELECT count(DISTINCT (vehicle_id, sequence_number)) FROM pings WHERE $where;"))
    $stored = [long]$rows[0]
    $distinct = [long]$rows[1]
    $lost = $Sim.Accepted - $distinct
    $duplicates = $stored - $distinct
    Write-Host ''
    Write-Host "Pings this run sent (sequence numbers used)   : $allocated"
    Write-Host "Pings accepted by the API (HTTP 202)          : $($Sim.Accepted)"
    Write-Host "Rows in Citus for exactly those pings         : $stored"
    Write-Host "Distinct (vehicle_id, sequence_number) of them: $distinct"
    Write-Host "Lost (accepted but not in Citus)              : $lost"
    Write-Host "Duplicates (rows minus distinct)              : $duplicates"
    $ok = ($lost -eq 0) -and ($duplicates -eq 0) -and ($allocated -eq $Sim.Expected)
    if ($Sim.Failed -gt 0) {
        # A failed request got no 202: Kafka may or may not have stored it, so it is
        # neither counted as sent nor as lost. It can only show up as an extra row.
        Write-Host "Note: $($Sim.Failed) requests failed; they are not counted as accepted."
        $ok = $ok -and ($distinct -le $allocated)
    }
    return $ok
}

function Write-TableHeader {
    Write-Host ''
    Write-Host ('{0,-9}  {1,-7}  {2,7}  {3,6}  {4,11}  {5}' -f 'TIME UTC', 'PHASE', 'WRITERS', 'LAG', 'CITUS ROWS', 'NOTE')
}

function Write-Row {
    param([string]$Phase, [int]$Writers, [long]$Lag, [long]$Rows, [string]$Note)
    Write-Host ('{0,-9}  {1,-7}  {2,7}  {3,6}  {4,11}  {5}' -f (Get-Now), $Phase, $Writers, $Lag, $Rows, $Note)
}

function Write-Result {
    param([bool]$Ok)
    Write-Host ''
    if ($Ok) {
        Write-Host "RESULT: PASS ($Test)"
    } else {
        Write-Host "RESULT: FAIL ($Test)"
        exit 1
    }
}

# ---------------------------------------------------------------- common preflight

$brokers = Get-ReadyBrokers
if ($brokers.Count -ne 3) {
    throw "Expected 3 ready Kafka brokers, found $($brokers.Count)."
}
$toolsPod = $brokers[0]
if ((Get-WriterReplicas) -lt 1) {
    throw 'The writer is not running. Scale it to 1 before testing.'
}

# ---------------------------------------------------------------- tests

switch ($Test) {
    'EndToEnd' {
        Write-Step "Test a: $Vehicles vehicles x $Duration s through the ALB, API in Kafka mode"
        $alb = Get-AlbHost
        $null = Wait-LagZero $toolsPod 120
        $countBefore = Get-CitusTotal
        Write-Step "Citus rows before: $countBefore, writer lag: 0"
        $before = Get-Sequences
        $run = Start-Simulator $alb
        $sim = Complete-Simulator $run
        $after = Get-Sequences
        Write-Step 'Simulator finished; waiting for the writer to catch up (lag 0)'
        $catchUp = Wait-LagZero $toolsPod 300
        $countAfter = Get-CitusTotal
        Write-Step ("Writer lag 0 after {0:N0} s; Citus rows {1} -> {2} (+{3})" -f
            $catchUp, $countBefore, $countAfter, ($countAfter - $countBefore))
        $ok = Test-RunInCitus $before $after $sim
        $ok = $ok -and (($countAfter - $countBefore) -eq $sim.Accepted)
        Write-Result $ok
    }

    'WriterOutage' {
        Write-Step "Test b: writer outage. $Vehicles vehicles x $Duration s sent while the writer is stopped"
        $alb = Get-AlbHost
        $null = Wait-LagZero $toolsPod 120
        $countBefore = Get-CitusTotal
        Write-TableHeader
        Write-Row 'BEFORE' (Get-WriterReplicas) 0 $countBefore 'writer running, nothing waiting'
        $peakLag = 0
        $scaledDown = $false
        try {
            & kubectl -n $namespace scale $writer --replicas=0 | Out-Null
            if ($LASTEXITCODE -ne 0) { throw 'Could not scale the writer to 0.' }
            $scaledDown = $true
            for ($i = 0; $true; $i++) {
                $pods = @(& kubectl -n $namespace get pods -l app=geopulse-kafka-writer -o name)
                if ($LASTEXITCODE -ne 0) { throw 'Could not list the writer pods.' }
                if ($pods.Count -eq 0) { break }
                if ($i -ge 60) { throw 'The writer pod did not stop within 2 minutes.' }
                Start-Sleep -Seconds 2
            }
            Write-Row 'DURING' (Get-WriterReplicas) (Get-WriterLag $toolsPod).Lag (Get-CitusTotal) 'writer scaled to 0'

            $before = Get-Sequences
            $run = Start-Simulator $alb
            Write-Row 'DURING' 0 (Get-WriterLag $toolsPod).Lag (Get-CitusTotal) 'simulator started'
            while (-not $run.Process.HasExited) {
                Start-Sleep -Seconds 5
                $lag = (Get-WriterLag $toolsPod).Lag
                $peakLag = [math]::Max($peakLag, $lag)
                Write-Row 'DURING' (Get-WriterReplicas) $lag (Get-CitusTotal) ''
            }
            Write-Host ''
            $sim = Complete-Simulator $run
            $after = Get-Sequences
            Write-Host ''
            $lag = (Get-WriterLag $toolsPod).Lag
            $peakLag = [math]::Max($peakLag, $lag)
            $countDuring = Get-CitusTotal
            Write-Row 'DURING' (Get-WriterReplicas) $lag $countDuring 'simulator finished; pings wait in Kafka'

            $restartAt = Get-Date
            & kubectl -n $namespace scale $writer --replicas=1 | Out-Null
            if ($LASTEXITCODE -ne 0) { throw 'Could not scale the writer back to 1.' }
            $scaledDown = $false
            Write-Row 'AFTER' (Get-WriterReplicas) $lag $countDuring 'writer scaled back to 1'
            $null = Wait-LagZero $toolsPod 300 -Show
            $drain = ((Get-Date) - $restartAt).TotalSeconds
        } finally {
            if ($scaledDown) {
                Write-Step 'Restoring the writer to 1 replica after an error'
                & kubectl -n $namespace scale $writer --replicas=1 | Out-Null
            }
        }
        $countAfter = Get-CitusTotal
        Write-Host ''
        Write-Host "Citus rows while the writer was stopped : $countBefore -> $countDuring (change $($countDuring - $countBefore))"
        Write-Host "Peak consumer lag                       : $peakLag"
        Write-Host ("Lag back to 0, after scaling up the writer: {0:N0} s (includes pod start)" -f $drain)
        Write-Host "Citus rows after recovery               : $countAfter (+$($countAfter - $countBefore))"
        $ok = Test-RunInCitus $before $after $sim
        $whole = @(Invoke-Citus ("SELECT count(*) FROM pings;`n" +
                "SELECT count(DISTINCT (vehicle_id, sequence_number)) FROM pings;"))
        Write-Host "Whole table: $($whole[0]) rows, $($whole[1]) distinct (vehicle_id, sequence_number)"
        $ok = $ok -and ($countDuring -eq $countBefore) -and ($peakLag -ge $sim.Accepted) -and
            (($countAfter - $countBefore) -eq $sim.Accepted) -and ([long]$whole[0] -eq [long]$whole[1])
        Write-Result $ok
    }

    'BrokerLoss' {
        Write-Step "Test c: broker loss. $Vehicles vehicles x $Duration s; one broker pod is deleted"
        $alb = Get-AlbHost
        $null = Wait-LagZero $toolsPod 120
        $under = @(Invoke-KafkaTool $toolsPod 'kafka-topics.sh' @('--describe', '--under-replicated-partitions') |
                Where-Object { $_ -match 'Partition:' })
        if ($under.Count -ne 0) {
            throw 'Some partitions are under-replicated before the test; wait until all are in sync.'
        }
        # Delete the broker that leads partition 0 of pings, so leadership must move.
        $describe = Invoke-KafkaTool $toolsPod 'kafka-topics.sh' @('--describe', '--topic', 'pings')
        $p0 = @($describe | Where-Object { $_ -match 'Partition:\s*0\s' })[0]
        if ($p0 -notmatch 'Leader:\s*(\d+)') { throw 'Could not find the leader of pings partition 0.' }
        $victim = "geopulse-brokers-$($Matches[1])"
        if ($brokers -notcontains $victim) { throw "Unexpected leader pod name: $victim" }
        $toolsPod = @($brokers | Where-Object { $_ -ne $victim })[0]
        Write-Step ("pings partition 0 before: " + ("$p0".Trim() -replace '\s+', ' '))

        $podBefore = ((& kubectl -n $kafkaNamespace get pod $victim -o json) -join "`n") | ConvertFrom-Json
        $claim = @($podBefore.spec.volumes | Where-Object { $_.persistentVolumeClaim })[0].persistentVolumeClaim.claimName
        $pvcBefore = ((& kubectl -n $kafkaNamespace get pvc $claim -o json) -join "`n") | ConvertFrom-Json
        Write-Step "Victim: $victim (pod uid $($podBefore.metadata.uid))"
        Write-Step "  volume claim $claim -> volume $($pvcBefore.spec.volumeName)"

        $countBefore = Get-CitusTotal
        $before = Get-Sequences
        $run = Start-Simulator $alb
        Write-Step 'Simulator started; deleting the broker pod in 15 s'
        Start-Sleep -Seconds 15
        $deletedAt = Get-Date
        & kubectl -n $kafkaNamespace delete pod $victim --wait=false | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Could not delete $victim." }
        Write-Step "Deleted pod $victim"

        $readyAt = $null
        while (-not $readyAt) {
            Start-Sleep -Seconds 2
            if (((Get-Date) - $deletedAt).TotalSeconds -gt 600) { throw "$victim did not come back within 10 minutes." }
            $json = (& kubectl -n $kafkaNamespace get pod $victim -o json --ignore-not-found) -join "`n"
            if (-not $json) { continue }
            $pod = $json | ConvertFrom-Json
            $ready = @($pod.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' }).Count -eq 1
            if ($pod.metadata.uid -ne $podBefore.metadata.uid -and $ready) {
                $readyAt = Get-Date
                $podAfter = $pod
            }
        }
        $recovery = ($readyAt - $deletedAt).TotalSeconds
        Write-Step ("New $victim Ready {0:N1} s after deletion (pod uid $($podAfter.metadata.uid))" -f $recovery)
        $claimAfter = @($podAfter.spec.volumes | Where-Object { $_.persistentVolumeClaim })[0].persistentVolumeClaim.claimName
        $pvcAfter = ((& kubectl -n $kafkaNamespace get pvc $claimAfter -o json) -join "`n") | ConvertFrom-Json
        Write-Step "  volume claim $claimAfter -> volume $($pvcAfter.spec.volumeName)"
        $sameVolume = ($claimAfter -eq $claim) -and ($pvcAfter.metadata.uid -eq $pvcBefore.metadata.uid) -and
            ($pvcAfter.spec.volumeName -eq $pvcBefore.spec.volumeName)
        Write-Step "  same claim and same volume as before: $sameVolume"

        $inSyncAt = $null
        while (-not $inSyncAt) {
            $under = @(Invoke-KafkaTool $toolsPod 'kafka-topics.sh' @('--describe', '--under-replicated-partitions') |
                    Where-Object { $_ -match 'Partition:' })
            if ($under.Count -eq 0) {
                $inSyncAt = Get-Date
            } elseif (((Get-Date) - $deletedAt).TotalSeconds -gt 900) {
                throw "$($under.Count) partitions are still under-replicated."
            } else {
                Start-Sleep -Seconds 3
            }
        }
        Write-Step ("All partitions back to 3 in-sync copies {0:N1} s after deletion" -f ($inSyncAt - $deletedAt).TotalSeconds)
        $describe = Invoke-KafkaTool $toolsPod 'kafka-topics.sh' @('--describe', '--topic', 'pings')
        $p0 = @($describe | Where-Object { $_ -match 'Partition:\s*0\s' })[0]
        Write-Step ("pings partition 0 after: " + ("$p0".Trim() -replace '\s+', ' '))

        Write-Step 'Waiting for the simulator to finish'
        $sim = Complete-Simulator $run
        $after = Get-Sequences
        $null = Wait-LagZero $toolsPod 300
        $countAfter = Get-CitusTotal
        Write-Step "Writer lag 0; Citus rows $countBefore -> $countAfter (+$($countAfter - $countBefore))"
        $ok = Test-RunInCitus $before $after $sim
        $ok = $ok -and $sameVolume -and (($countAfter - $countBefore) -eq $sim.Accepted)
        Write-Result $ok
    }

    'DeadLetter' {
        Write-Step 'Test d: three broken messages on the pings topic'
        $null = Wait-LagZero $toolsPod 120
        $offsets = Invoke-KafkaTool $toolsPod 'kafka-get-offsets.sh' @('--topic', 'pings-dlq')
        $dlqBefore = [long](("$(@($offsets)[0])".Trim() -split ':')[-1])
        Write-Step "pings-dlq end offset before: $dlqBefore"

        # 1. not JSON  2. valid ping but no sequence_number  3. latitude out of range
        $messages = @(
            'this is not json',
            '{"vehicle_id":"dlq-test","latitude":40.75,"longitude":-73.98,"speed_kmh":12.5}',
            '{"vehicle_id":"dlq-test","sequence_number":1,"latitude":123.0,"longitude":-73.98,"speed_kmh":12.5}'
        )
        $messages | ForEach-Object { Write-Host "  sending: $_" }
        $null = Invoke-Quiet 'kafka-console-producer.sh' {
            ($messages -join "`n") | & kubectl -n $kafkaNamespace exec -i $toolsPod -c kafka -- `
                env 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' /opt/kafka/bin/kafka-console-producer.sh `
                --bootstrap-server $bootstrap --topic pings
        }
        Write-Step 'Sent to pings; waiting for the writer'

        $dlqAfter = $dlqBefore
        for ($i = 0; ($i -lt 30) -and ($dlqAfter -lt $dlqBefore + 3); $i++) {
            Start-Sleep -Seconds 2
            $offsets = Invoke-KafkaTool $toolsPod 'kafka-get-offsets.sh' @('--topic', 'pings-dlq')
            $dlqAfter = [long](("$(@($offsets)[0])".Trim() -split ':')[-1])
        }
        Write-Step "pings-dlq end offset after: $dlqAfter (+$($dlqAfter - $dlqBefore))"
        Write-Host ''
        Write-Host 'The new pings-dlq messages:'
        $dlq = Invoke-KafkaTool $toolsPod 'kafka-console-consumer.sh' @('--topic', 'pings-dlq', '--partition', '0',
            '--offset', "$dlqBefore", '--max-messages', '3', '--timeout-ms', '20000')
        # Each dead-letter message is JSON: reason, original text, original bytes (base64)
        # and source position. Shown one field per line; the validation reason is cut
        # before its "[type=..." details and help link, which add nothing here.
        foreach ($json in @($dlq | Where-Object { $_ -match '^\{' })) {
            $m = $json | ConvertFrom-Json
            $reason = (@($m.reason -split "`n" | ForEach-Object { $_.Trim() } |
                    Where-Object { $_ -and $_ -notlike 'For further information*' }) -join ' / ') -replace '\s*\[type=.*$', ''
            Write-Host "  reason  : $reason"
            Write-Host "  original: $($m.original)"
            Write-Host ("  source  : topic {0}, partition {1}, offset {2}; exact bytes kept as base64 ({3} chars)" -f
                $m.source.topic, $m.source.partition, $m.source.offset, "$($m.original_base64)".Length)
            Write-Host ''
        }
        Write-Host ''
        $null = Wait-LagZero $toolsPod 120
        Write-Step 'Writer lag on pings: 0 (it moved past the broken messages)'
        $inCitus = [long](@(Invoke-Citus "SELECT count(*) FROM pings WHERE vehicle_id = 'dlq-test';")[0])
        Write-Step "Rows in Citus from the broken messages: $inCitus"
        $logs = @(& kubectl -n $namespace logs $writer --since=10m | Where-Object { $_ -match 'pings-dlq' })
        Write-Host ''
        Write-Host "Writer log lines about pings-dlq (last 10 minutes): $($logs.Count)"
        $logs | Select-Object -Last 3 | ForEach-Object { Write-Host "  $_" }
        Write-Result (($dlqAfter - $dlqBefore) -eq 3 -and $inCitus -eq 0)
    }
}
