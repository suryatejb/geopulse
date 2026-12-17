<#
Load test for GeoPulse on EKS (Stage 7). k6 runs as a Kubernetes Job on the load
generator's own Spot node and sends pings to the API's in-cluster Service (not through
the ALB), so the load generator never competes with GeoPulse for CPU.

  Loadgen   -Nodes 1 or 0: scales the Spot node group `loadgen-*` and waits until the
            node is Ready (1) or gone (0). Scale it back to 0 before teardown.
  Ladder    Steps of rising rate (default 250, 500, 750, 1000, 1500, 2000, 3000 pings a
            second), each held -HoldSeconds (180). Every vehicle sends one ping a second
            (vehicles = rate). Climbing stops at the first step where any of these holds:
              - more than -ErrorLimitPct (1 %) of the pings were refused, unanswered in
                5 s, or not sent at all (k6 "dropped" them);
              - k6's p95 latency is above -P95LimitMs (250 ms);
              - the Kafka lag is still growing at the end of the step: at least
                -LagFloor (2,000) waiting, and at least -LagGrowthLimit (1,000) more than
                60 s earlier.
            Per step: k6's numbers, Kafka lag and writer count every 15 s, rows stored per
            second (writers' Kafka offsets), the API's own p95, and CPU and memory per
            component and node, all over the last 2 minutes of sending.
  FollowUp  A second ladder with one change (-Change): the writers in batch mode
            (WriterBatch, -WriterBatchSize, default 500) or more API pods (ApiReplicas,
            -ApiReplicas, default 4). From -Rate (default: the rate where the latest
            ladder stopped) up through the remaining -Rates, same hold and stop rules,
            stopping at the first failing step. Afterwards the change is undone. Prints
            both ladders in one table.
  ZeroLoss  For the highest passing step of the ladder and of the follow-up (or -RunId): waits
            until the writers have caught up, then looks up every ping k6 sent in Citus
            (load_check.py pairs): 0 lost, 0 unexpected, 0 duplicates.

Results (k6 logs and one JSON line per step) go to %LOCALAPPDATA%\geopulse-load, outside
the repository. Nothing here prints a password, a Secret or the ALB address. Prometheus is
read with promtool in its pod (no port-forward); Citus through psql in its pod.

-Local runs the same steps on the local kind cluster (no Spot node, small k6 requests),
for the offline dry run. Example (EKS):
  .\infra\kubernetes\eks\load-tests.ps1 -Test Loadgen -Nodes 1
  .\infra\kubernetes\eks\load-tests.ps1 -Test Ladder
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('Loadgen', 'Ladder', 'FollowUp', 'ZeroLoss')]
    [string]$Test,
    [ValidateRange(-1, 1)]
    [int]$Nodes = -1,
    # Comma-separated, as text: powershell -File would read 20,40 as the number 2040.
    [string]$Rates = '250,500,750,1000,1500,2000,3000',
    [int]$Rate = 0,
    # The follow-up's one change: the writers in batch mode, or more API pods.
    [ValidateSet('WriterBatch', 'ApiReplicas')]
    [string]$Change = 'WriterBatch',
    [ValidateRange(2, 1000)]
    [int]$WriterBatchSize = 500,
    [ValidateRange(1, 10)]
    [int]$ApiReplicas = 4,
    [string]$RunId = '',
    [ValidateRange(30, 600)]
    [int]$HoldSeconds = 180,
    [ValidateRange(5, 120)]
    [int]$MaxMinutes = 60,
    [double]$P95LimitMs = 250,
    [double]$ErrorLimitPct = 1,
    [int]$LagFloor = 2000,
    [int]$LagGrowthLimit = 1000,
    [switch]$Local,
    [string]$Region = 'us-east-1',
    [string]$ClusterName = 'geopulse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$python = Join-Path $repoRoot '.venv\Scripts\python.exe'
$checker = Join-Path $PSScriptRoot 'load_check.py'
$k6Script = Join-Path $repoRoot 'infra\loadtest\ping-load.js'
$namespace = 'geopulse'
$writer = 'geopulse-kafka-writer'
$jobName = 'geopulse-k6'
$configMap = 'geopulse-k6-script'
$k6Image = 'grafana/k6:2.4.0@sha256:d41bb79cd8de5a7ad619b53570e3712633e8bff0937010a5c6c57a4747e7a276'
$apiUrl = 'http://geopulse-api.geopulse.svc.cluster.local:8000/api/v1/pings'
$promPod = $null
$resultsRoot = Join-Path $env:LOCALAPPDATA 'geopulse-load'
$utf8 = New-Object System.Text.UTF8Encoding $false
$rateList = @($Rates -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ } | ForEach-Object { [int]$_ })
if (-not $rateList.Count -or @($rateList | Where-Object { $_ -lt 1 -or $_ -gt 20000 }).Count) { throw "-Rates must be pings per second between 1 and 20000, for example '250,500,1000'." }

if ($Local) {
    $env:KUBECONFIG = Join-Path $repoRoot '.geopulse\kubeconfig'
    $resultsRoot = Join-Path $env:LOCALAPPDATA 'geopulse-load-local'
}
$context = & kubectl config current-context
if ($Local) {
    if ($LASTEXITCODE -ne 0 -or $context -ne 'kind-geopulse') { throw 'The kind cluster geopulse is not the current context.' }
} elseif ($LASTEXITCODE -ne 0 -or $context -notlike "*:cluster/$ClusterName") {
    throw "kubectl must point at the EKS cluster '$ClusterName'."
}
if (-not (Test-Path -LiteralPath $python)) { throw "The project virtual environment is missing: $python" }
$null = New-Item -ItemType Directory -Force -Path $resultsRoot

# ---------------------------------------------------------------- helpers

function Get-Now { return (Get-Date).ToUniversalTime().ToString('HH:mm:ss') }
function Get-Epoch { return [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() }
function Format-Utc { param([long]$Epoch) return [DateTimeOffset]::FromUnixTimeSeconds($Epoch).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ssZ') }
function Write-Step { param([string]$Text) Write-Host "[$(Get-Now)] $Text" }

# Runs a native command and returns its standard output; standard error is dropped and a
# failure is reported by exit code (Windows PowerShell 5.1 turns redirected stderr into
# errors under 'Stop', hence the local 'Continue').
function Invoke-Quiet {
    param([string]$What, [scriptblock]$Command)
    $ErrorActionPreference = 'Continue'
    $output = & $Command 2>$null
    if ($LASTEXITCODE -ne 0) { throw "$What failed (exit code $LASTEXITCODE)." }
    return @($output)
}
function Invoke-Lenient {
    param([scriptblock]$Command)
    $ErrorActionPreference = 'Continue'
    return @(& $Command 2>$null)
}

# SQL goes to psql as a base64 argument, decoded inside the pod: no standard input through
# kubectl exec (see aws-lessons-learned entry 44).
function Invoke-Citus {
    param([string]$Sql)
    $encoded = [Convert]::ToBase64String($utf8.GetBytes($Sql))
    return Invoke-Quiet 'psql' {
        & kubectl -n $namespace exec statefulset/geopulse-citus-coordinator -- sh -c `
            'echo $1 | base64 -d | psql -U geopulse -d geopulse -At -v ON_ERROR_STOP=1' sh $encoded
    }
}
function Get-CitusTotal { return [long](@(Invoke-Citus 'SELECT count(*) FROM pings;')[0]) }

# One Prometheus instant query, run by promtool inside the Prometheus pod (kubectl exec goes
# through the kubelet port, which the EKS control plane can reach; its service proxy to
# port 9090 is blocked by the node security group). Returns the result vector (each item:
# .metric and .value = [time, "number"]). Windows PowerShell 5.1 drops double quotes inside
# native arguments unless they are written as \".
function Invoke-Prom {
    param([string]$Query, [long]$At = 0)
    if (-not $script:promPod) {
        $script:promPod = "$((Invoke-Quiet 'find the Prometheus pod' {
            & kubectl -n monitoring get pods -l app.kubernetes.io/name=prometheus -o 'jsonpath={.items[0].metadata.name}'
        }) -join '')"
        if (-not $script:promPod) { throw 'No Prometheus pod in the monitoring namespace.' }
    }
    $expr = if ($PSVersionTable.PSVersion.Major -lt 7) { $Query.Replace('"', '\"') } else { $Query }
    $time = if ($At -gt 0) { $At } else { Get-Epoch }
    $json = Invoke-Quiet 'Prometheus query' {
        & kubectl -n monitoring exec $script:promPod -c prometheus --request-timeout=60s -- `
            promtool query instant --format=json "--time=$time" http://localhost:9090 $expr
    }
    $answer = ConvertFrom-Json ($json -join '')
    if ($null -eq $answer) { return @() }
    return @($answer)
}
function Get-PromNumber {
    param([string]$Query, [long]$At = 0)
    $result = @(Invoke-Prom $Query $At)
    if ($result.Count -eq 0) { return $null }
    $value = [double]::Parse($result[0].value[1], [Globalization.CultureInfo]::InvariantCulture)
    if ([double]::IsNaN($value)) { return $null }
    return $value
}
# Pings waiting for the writers. Kafka Exporter reports the writer group only once it has
# stored something; before the first ping (a fresh cluster) there is no backlog, so a
# missing value counts as 0 as long as the exporter reports the topic itself.
function Get-Lag {
    $lag = Get-PromNumber 'sum(kafka_consumergroup_lag{consumergroup="geopulse-ping-writer",topic="pings"})'
    if ($null -ne $lag) { return $lag }
    $topic = Get-PromNumber 'count(kafka_topic_partition_current_offset{topic="pings"})'
    if ($null -ne $topic -and $topic -gt 0) { return 0 }
    return $null
}
function Get-Writers {
    $n = Invoke-Lenient { & kubectl -n $namespace get deployment $writer -o 'jsonpath={.status.availableReplicas}' }
    if (-not "$($n -join '')") { return 0 }
    return [int]"$($n -join '')"
}

function Wait-LagBelow {
    param([double]$Limit, [int]$Seconds, [string]$Why)
    $deadline = (Get-Epoch) + $Seconds
    while ((Get-Epoch) -lt $deadline) {
        $lag = Get-Lag
        if ($null -ne $lag -and $lag -lt $Limit) { return $lag }
        Start-Sleep -Seconds 10
    }
    throw "The Kafka lag did not fall below $Limit within $Seconds s ($Why)."
}

function Get-CpuByComponent {
    param([long]$At)
    $parts = [ordered]@{
        api_cores     = @('geopulse', 'geopulse-api-.*')
        writer_cores  = @('geopulse', 'geopulse-kafka-writer-.*')
        broker_cores  = @('kafka', 'geopulse-brokers-.*')
        citus_cores   = @('geopulse', 'geopulse-citus-(coordinator|workers)-.*')
        spark_cores   = @('geopulse', 'geopulse-(live-statistics|lake-archiver)-.*')
        k6_cores      = @('geopulse', 'geopulse-k6-.*')
    }
    $out = [ordered]@{}
    foreach ($name in $parts.Keys) {
        $ns, $pods = $parts[$name]
        $selector = 'namespace="' + $ns + '",pod=~"' + $pods + '",container!="",container!="POD"'
        $cpu = Get-PromNumber ('sum(rate(container_cpu_usage_seconds_total{' + $selector + '}[2m]))') $At
        $mem = Get-PromNumber ('max(container_memory_working_set_bytes{' + $selector + '})') $At
        $out[$name] = if ($null -eq $cpu) { 0 } else { [math]::Round($cpu, 2) }
        $out[($name -replace '_cores$', '_max_pod_mib')] = if ($null -eq $mem) { 0 } else { [math]::Round($mem / 1MB) }
    }
    return $out
}

# Node CPU and memory in %, with nodes named by role (core-1.., loadgen) instead of their
# private addresses.
function Get-NodeUsage {
    param([long]$At)
    $names = @{}
    foreach ($row in (Invoke-Prom 'kube_node_info' $At)) { $names[$row.metric.internal_ip] = $row.metric.node }
    $roles = @{}
    $nodeList = (Invoke-Quiet 'kubectl get nodes' { & kubectl get nodes -o json }) -join "`n" | ConvertFrom-Json
    $core = 0
    foreach ($node in ($nodeList.items | Sort-Object { $_.metadata.name })) {
        if ($node.metadata.labels.'geopulse.io/pool' -eq 'loadgen') { $roles[$node.metadata.name] = 'loadgen' }
        else { $core++; $roles[$node.metadata.name] = "core-$core" }
    }
    $usage = @{}
    $cpuQuery = '100 * (1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[2m])))'
    $memQuery = '100 * (1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)'
    foreach ($pair in @(@('cpu', $cpuQuery), @('mem', $memQuery))) {
        foreach ($row in (Invoke-Prom $pair[1] $At)) {
            $ip = ($row.metric.instance -split ':')[0]
            $role = $roles[$names[$ip]]
            if (-not $role) { continue }
            if (-not $usage.ContainsKey($role)) { $usage[$role] = @{} }
            $usage[$role][$pair[0]] = [math]::Round([double]::Parse($row.value[1], [Globalization.CultureInfo]::InvariantCulture))
        }
    }
    return (($usage.Keys | Sort-Object) | ForEach-Object { "$_ $($usage[$_]['cpu'])%/$($usage[$_]['mem'])%" }) -join ', '
}

function Set-K6Script {
    $yaml = Invoke-Quiet 'k6 script ConfigMap' {
        & kubectl -n $namespace create configmap $configMap "--from-file=ping-load.js=$k6Script" --dry-run=client -o yaml
    }
    $null = Invoke-Quiet 'kubectl apply (k6 script)' { ($yaml -join "`n") | & kubectl apply -f - }
}

function Remove-K6Job {
    $null = Invoke-Lenient { & kubectl -n $namespace delete job $jobName --ignore-not-found --wait=true --timeout=120s }
}

function Start-K6Job {
    param([int]$StepRate, [string]$StepRunId)
    $placement = @'
      nodeSelector:
        geopulse.io/pool: loadgen
      tolerations:
        - key: dedicated
          operator: Equal
          value: loadgen
          effect: NoSchedule
'@
    $requests = "cpu: '2'`n              memory: 2Gi"
    if ($Local) { $placement = ''; $requests = "cpu: 250m`n              memory: 256Mi" }
    $deadline = $HoldSeconds + 120
    $job = @"
apiVersion: batch/v1
kind: Job
metadata:
  name: $jobName
  namespace: $namespace
  labels:
    app: geopulse-k6
spec:
  backoffLimit: 0
  activeDeadlineSeconds: $deadline
  template:
    metadata:
      labels:
        app: geopulse-k6
    spec:
      restartPolicy: Never
$placement
      containers:
        - name: k6
          image: $k6Image
          args: ["run", "--quiet", "/scripts/ping-load.js"]
          env:
            - {name: RATE, value: "$StepRate"}
            - {name: VEHICLES, value: "$StepRate"}
            - {name: DURATION, value: "${HoldSeconds}s"}
            - {name: TEST_RUN_ID, value: "$StepRunId"}
            - {name: API_URL, value: "$apiUrl"}
            - {name: TIMEOUT, value: "5s"}
            - {name: MAX_VUS, value: "2000"}
            - {name: LOG_FAILURES, value: "1"}
          resources:
            requests:
              $requests
            limits:
              memory: 6Gi
          volumeMounts:
            - {name: script, mountPath: /scripts}
      volumes:
        - name: script
          configMap:
            name: $configMap
"@
    $null = Invoke-Quiet 'kubectl apply (k6 job)' { $job | & kubectl apply -f - }
}

function Get-JobState {
    $done = "$((Invoke-Lenient { & kubectl -n $namespace get job $jobName -o 'jsonpath={.status.succeeded}/{.status.failed}' }) -join '')"
    if ($done -like '1/*') { return 'Succeeded' }
    if ($done -match '/[1-9]') { return 'Failed' }
    return 'Running'
}

# Runs one load step and returns its record (also appended to $StepsFile).
function Invoke-LoadStep {
    param([int]$StepRate, [string]$Label, [string]$StepsFile, [string]$Folder, [int]$WriterBatch = 1)
    $stepRunId = 's' + $StepRate + '-' + [guid]::NewGuid().ToString('N').Substring(0, 6)
    Write-Step "$Label`: $StepRate pings/s for $HoldSeconds s ($StepRate vehicles, run ID $stepRunId)"
    $settled = Wait-LagBelow 1000 180 'before the step'
    Remove-K6Job
    $citusBefore = Get-CitusTotal
    Start-K6Job $StepRate $stepRunId
    $running = $false
    for ($i = 0; ($i -lt 90) -and (-not $running); $i++) {
        $phase = "$((Invoke-Lenient { & kubectl -n $namespace get pods -l "job-name=$jobName" -o 'jsonpath={.items[0].status.phase}' }) -join '')"
        $running = ($phase -eq 'Running' -or $phase -eq 'Succeeded')
        if (-not $running) { Start-Sleep -Seconds 2 }
    }
    if (-not $running) { Remove-K6Job; throw 'The k6 pod did not start within 3 minutes. Check: kubectl -n geopulse describe pods -l app=geopulse-k6' }
    $start = Get-Epoch
    $samples = New-Object System.Collections.Generic.List[string]
    $hardStop = $start + $HoldSeconds + 180
    $state = 'Running'
    while ($state -eq 'Running') {
        Start-Sleep -Seconds 15
        $now = Get-Epoch
        $lag = Get-Lag
        $writers = Get-Writers
        # Only samples taken while k6 was still sending count for the stop rule.
        if ($null -ne $lag -and ($now - $start) -le ($HoldSeconds + 5)) { $samples.Add("$now`:$([math]::Round($lag))") }
        $lagText = if ($null -eq $lag) { '-' } else { '{0:N0}' -f $lag }
        Write-Host ("[{0}]   t+{1,3} s  Kafka lag {2,8}  writers {3}" -f (Get-Now), ($now - $start), $lagText, $writers)
        $state = Get-JobState
        if ($state -eq 'Running' -and $now -gt $hardStop) {
            Remove-K6Job
            throw "Step $StepRate stopped: the k6 job ran past its hard limit ($($HoldSeconds + 180) s)."
        }
    }
    $end = Get-Epoch
    $log = Join-Path $Folder "k6-$stepRunId.log"
    $lines = Invoke-Quiet 'k6 log' { & kubectl -n $namespace logs "job/$jobName" }
    [IO.File]::WriteAllLines($log, [string[]]$lines, $utf8)
    if ($state -ne 'Succeeded') { Write-Step "The k6 job ended as $state (its result is still read below)." }
    $citusAfter = Get-CitusTotal
    # Rates, latency and CPU are read for the last 2 minutes of sending, which ended at
    # $holdEnd (k6 sends for exactly -HoldSeconds after it starts).
    $holdEnd = [math]::Min($end, $start + $HoldSeconds)
    $evaluated = Invoke-Quiet 'step check' {
        & $python $checker step --k6-log $log --lag ($samples -join ',') --p95-limit-ms $P95LimitMs `
            --error-limit-pct $ErrorLimitPct --lag-floor $LagFloor --lag-growth-limit $LagGrowthLimit
    }
    $record = ($evaluated -join '') | ConvertFrom-Json
    $api95 = Get-PromNumber 'histogram_quantile(0.95, sum by (le) (rate(geopulse_http_request_duration_seconds_bucket{method="POST",route="/api/v1/pings"}[2m])))' $holdEnd
    $writerRate = Get-PromNumber 'sum(rate(kafka_consumergroup_current_offset{consumergroup="geopulse-ping-writer",topic="pings"}[2m]))' $holdEnd
    $kafkaRate = Get-PromNumber 'sum(rate(kafka_topic_partition_current_offset{topic="pings"}[2m]))' $holdEnd
    $extra = [ordered]@{
        label            = $Label
        writer_batch     = $WriterBatch
        api_replicas     = [int]"$((Invoke-Lenient { & kubectl -n $namespace get deployment geopulse-api -o 'jsonpath={.status.readyReplicas}' }) -join '')"
        start_utc        = Format-Utc $start
        end_utc          = Format-Utc $end
        lag_before       = [math]::Round($settled)
        writers          = Get-Writers
        stored_per_s     = if ($null -eq $writerRate) { 0 } else { [math]::Round($writerRate) }
        kafka_in_per_s   = if ($null -eq $kafkaRate) { 0 } else { [math]::Round($kafkaRate) }
        stored_in_step   = $citusAfter - $citusBefore
        api_p95_ms       = if ($null -eq $api95) { $null } else { [math]::Round($api95 * 1000, 1) }
        nodes            = Get-NodeUsage $holdEnd
        lag_samples      = ($samples -join ',')
    }
    foreach ($key in $extra.Keys) { $record | Add-Member -NotePropertyName $key -NotePropertyValue $extra[$key] -Force }
    $cpu = Get-CpuByComponent $holdEnd
    foreach ($key in $cpu.Keys) { $record | Add-Member -NotePropertyName $key -NotePropertyValue $cpu[$key] -Force }
    [IO.File]::AppendAllText($StepsFile, ($record | ConvertTo-Json -Compress -Depth 4) + "`n", $utf8)
    Remove-K6Job

    $verdict = if ($record.passed) { 'pass' } else { 'STOP: ' + ($record.reasons -join '; ') }
    Write-Step ("{0}/s: sent {1:N0}/s, accepted {2:N0}, errors {3}%, p50/p95/p99 {4}/{5}/{6} ms, API p95 {7} ms, lag {8:N0}, writers {9}, stored {10:N0}/s -> {11}" -f `
        $StepRate, $record.achieved_per_s, $record.accepted, $record.error_pct, $record.p50_ms, $record.p95_ms,
        $record.p99_ms, $record.api_p95_ms, $record.end_lag, $record.writers, $record.stored_per_s, $verdict)
    Write-Host ("  CPU cores: API {0}, writers {1}, Kafka {2}, Citus {3}, Spark {4}, k6 {5}; nodes (CPU/memory): {6}" -f `
        $record.api_cores, $record.writer_cores, $record.broker_cores, $record.citus_cores, $record.spark_cores,
        $record.k6_cores, $record.nodes)
    return $record
}

function Show-Table {
    param([string]$StepsFile)
    $table = Invoke-Quiet 'table' { & $python $checker table --steps $StepsFile }
    $table | ForEach-Object { Write-Host "  $_" }
}

function Get-LatestLadder {
    $pointer = Join-Path $resultsRoot 'latest-ladder.txt'
    if (-not (Test-Path -LiteralPath $pointer)) { throw 'No ladder has been run yet (no latest-ladder.txt).' }
    return (Get-Content -LiteralPath $pointer -Raw).Trim()
}
function Read-Steps {
    param([string]$File)
    if (-not (Test-Path -LiteralPath $File)) { return @() }
    return @(Get-Content -LiteralPath $File | Where-Object { $_.Trim() } | ForEach-Object { $_ | ConvertFrom-Json })
}

function Test-Prerequisites {
    if (-not $Local) {
        $loadgen = Invoke-Quiet 'kubectl get nodes' { & kubectl get nodes -l geopulse.io/pool=loadgen -o 'jsonpath={.items[*].metadata.name}' }
        if (-not "$($loadgen -join '')") { throw 'No load generator node. Run: .\infra\kubernetes\eks\load-tests.ps1 -Test Loadgen -Nodes 1' }
    }
    $null = Invoke-Quiet 'API rollout' { & kubectl -n $namespace rollout status deployment/geopulse-api --timeout=60s }
    if ($null -eq (Get-Lag)) { throw 'Prometheus has no Kafka numbers for the pings topic (is Kafka Exporter running?).' }
}

# ---------------------------------------------------------------- tests

switch ($Test) {
    'Loadgen' {
        if ($Local) { throw 'There is no load generator node group on kind.' }
        if ($Nodes -lt 0) { throw 'Give -Nodes 1 (scale up for the test) or -Nodes 0 (scale down afterwards).' }
        $groups = (Invoke-Quiet 'aws eks list-nodegroups' {
            & aws eks list-nodegroups --cluster-name $ClusterName --region $Region --query nodegroups --output text
        }) -join ' ' -split '\s+' | Where-Object { $_ -like 'loadgen*' }
        if (@($groups).Count -ne 1) { throw 'Expected exactly one loadgen node group.' }
        Write-Step "Scaling the load generator node group to $Nodes"
        $null = Invoke-Quiet 'aws eks update-nodegroup-config' {
            & aws eks update-nodegroup-config --cluster-name $ClusterName --region $Region --nodegroup-name $groups `
                --scaling-config "minSize=0,maxSize=1,desiredSize=$Nodes" --query update.status --output text
        }
        $deadline = (Get-Epoch) + 600
        while ($true) {
            $nodesJson = (Invoke-Quiet 'kubectl get nodes' { & kubectl get nodes -l geopulse.io/pool=loadgen -o json }) -join "`n" | ConvertFrom-Json
            $ready = @($nodesJson.items | Where-Object { ($_.status.conditions | Where-Object { $_.type -eq 'Ready' }).status -eq 'True' })
            if ($Nodes -eq 1 -and $ready.Count -eq 1) {
                $l = $ready[0].metadata.labels
                Write-Step ("Load generator node Ready: {0}, {1}, {2} vCPU, taint dedicated=loadgen:NoSchedule" -f `
                    $l.'node.kubernetes.io/instance-type', $l.'eks.amazonaws.com/capacityType', $ready[0].status.capacity.cpu)
                break
            }
            if ($Nodes -eq 0 -and @($nodesJson.items).Count -eq 0) { Write-Step 'No load generator node left.'; break }
            if ((Get-Epoch) -gt $deadline) {
                throw "The load generator node group did not reach $Nodes node(s) in 10 minutes. Check: aws eks describe-nodegroup (health issues, for example no Spot capacity)."
            }
            Start-Sleep -Seconds 15
        }
    }

    'Ladder' {
        Test-Prerequisites
        Set-K6Script
        $folder = Join-Path $resultsRoot ('ladder-' + (Get-Date).ToUniversalTime().ToString('yyyyMMdd-HHmm'))
        $null = New-Item -ItemType Directory -Force -Path $folder
        [IO.File]::WriteAllText((Join-Path $resultsRoot 'latest-ladder.txt'), $folder, $utf8)
        $stepsFile = Join-Path $folder 'steps.jsonl'
        $ladderStart = Get-Epoch
        $deadline = $ladderStart + 60 * $MaxMinutes
        Write-Step ("Ladder: {0} pings/s, {1} s each; stop at errors > {2}%, p95 > {3} ms, or lag still growing (>= {4:N0} and +{5:N0} in 60 s); whole run at most {6} min" -f `
            ($rateList -join ', '), $HoldSeconds, $ErrorLimitPct, $P95LimitMs, $LagFloor, $LagGrowthLimit, $MaxMinutes)
        $stoppedAt = $null
        foreach ($stepRate in $rateList) {
            if ((Get-Epoch) + $HoldSeconds + 300 -gt $deadline) {
                Write-Step "Time limit: not starting $stepRate pings/s (the whole ladder may take at most $MaxMinutes min)."
                break
            }
            $record = Invoke-LoadStep $stepRate 'ladder' $stepsFile $folder
            if (-not $record.passed) { $stoppedAt = $stepRate; break }
        }
        $ladderEnd = Get-Epoch
        Write-Host ''
        Write-Host 'Ladder results:'
        Show-Table $stepsFile
        $steps = Read-Steps $stepsFile
        $passing = @($steps | Where-Object { $_.passed })
        $highest = if ($passing.Count) { ($passing | Sort-Object target_rate | Select-Object -Last 1).target_rate } else { 'none' }
        Write-Host ''
        Write-Host "Highest passing step: $highest pings/s. Stopped at: $(if ($stoppedAt) { "$stoppedAt pings/s" } else { 'no stop (all steps passed)' })."
        Write-Host "Grafana range: --from $(Format-Utc ($ladderStart - 60)) --to $(Format-Utc ($ladderEnd + 120))"
    }

    'FollowUp' {
        Test-Prerequisites
        Set-K6Script
        $folder = Get-LatestLadder
        $ladder = Read-Steps (Join-Path $folder 'steps.jsonl')
        if ($Rate -le 0) {
            $stop = @($ladder | Where-Object { -not $_.passed })
            if (-not $stop.Count) { throw 'The latest ladder did not stop; give -Rate.' }
            $Rate = [int]$stop[0].target_rate
        }
        # The same steps as the ladder, from the rate where it stopped upwards.
        $followRates = @($Rate) + @($rateList | Where-Object { $_ -gt $Rate })
        $followFile = Join-Path $folder 'followup.jsonl'
        if (Test-Path -LiteralPath $followFile) { throw "A follow-up already ran for this ladder ($followFile)." }
        $start = Get-Epoch
        $deadline = $start + 60 * $MaxMinutes
        $apiBefore = [int]"$((Invoke-Quiet 'kubectl get deployment' { & kubectl -n $namespace get deployment geopulse-api -o 'jsonpath={.spec.replicas}' }) -join '')"
        $batch = 1
        if ($Change -eq 'WriterBatch') {
            $batch = $WriterBatchSize
            Write-Step ("Follow-up ladder: the writers in batch mode (WRITER_BATCH_SIZE={0}), everything else unchanged; {1} pings/s, same stop rules" -f `
                $WriterBatchSize, ($followRates -join ', '))
            $null = Invoke-Quiet 'kubectl set env' { & kubectl -n $namespace set env "deployment/$writer" "WRITER_BATCH_SIZE=$WriterBatchSize" }
            $null = Invoke-Quiet 'writer rollout' { & kubectl -n $namespace rollout status "deployment/$writer" --timeout=300s }
        } else {
            Write-Step ("Follow-up ladder: {0} API pods instead of {1}, everything else unchanged; {2} pings/s, same stop rules" -f `
                $ApiReplicas, $apiBefore, ($followRates -join ', '))
            $null = Invoke-Quiet 'kubectl scale' { & kubectl -n $namespace scale deployment/geopulse-api "--replicas=$ApiReplicas" }
            $null = Invoke-Quiet 'API rollout' { & kubectl -n $namespace rollout status deployment/geopulse-api --timeout=300s }
        }
        $stoppedAt = $null
        try {
            foreach ($stepRate in $followRates) {
                if ((Get-Epoch) + $HoldSeconds + 300 -gt $deadline) {
                    Write-Step "Time limit: not starting $stepRate pings/s (the follow-up may take at most $MaxMinutes min)."
                    break
                }
                $record = Invoke-LoadStep $stepRate 'follow-up' $followFile $folder $batch
                if (-not $record.passed) { $stoppedAt = $stepRate; break }
            }
            Write-Step 'Waiting for the writers to store everything (lag 0)'
            $null = Wait-LagBelow 1 600 'after the follow-up'
        } finally {
            if ($Change -eq 'WriterBatch') {
                Write-Step 'The writers go back to one ping at a time'
                $null = Invoke-Quiet 'kubectl set env' { & kubectl -n $namespace set env "deployment/$writer" 'WRITER_BATCH_SIZE-' }
                $null = Invoke-Quiet 'writer rollout' { & kubectl -n $namespace rollout status "deployment/$writer" --timeout=300s }
            } else {
                Write-Step "The API goes back to $apiBefore pods"
                $null = Invoke-Quiet 'kubectl scale' { & kubectl -n $namespace scale deployment/geopulse-api "--replicas=$apiBefore" }
                $null = Invoke-Quiet 'API rollout' { & kubectl -n $namespace rollout status deployment/geopulse-api --timeout=300s }
            }
        }
        $followEnd = Get-Epoch
        $compare = Join-Path $folder 'compare.jsonl'
        $rows = @($ladder | ForEach-Object { $_ | ConvertTo-Json -Compress -Depth 4 }) + @(Get-Content -LiteralPath $followFile)
        [IO.File]::WriteAllLines($compare, [string[]]$rows, $utf8)
        Write-Host ''
        Write-Host "The ladder, then the follow-up ($Change):"
        Show-Table $compare
        $passing = @(Read-Steps $followFile | Where-Object { $_.passed })
        $highest = if ($passing.Count) { ($passing | Sort-Object target_rate | Select-Object -Last 1).target_rate } else { 'none' }
        Write-Host ''
        Write-Host "Follow-up: highest passing step $highest pings/s. Stopped at: $(if ($stoppedAt) { "$stoppedAt pings/s" } else { 'no stop (all steps passed)' })."
        Write-Host "Grafana range: --from $(Format-Utc ($start - 60)) --to $(Format-Utc ($followEnd + 120))"
    }

    'ZeroLoss' {
        $folder = Get-LatestLadder
        $targets = @()
        if ($RunId) {
            $targets = @($RunId)
        } else {
            $passing = @(Read-Steps (Join-Path $folder 'steps.jsonl') | Where-Object { $_.passed })
            if ($passing.Count) { $targets += ($passing | Sort-Object target_rate | Select-Object -Last 1).run_id }
            # The follow-up's highest passing step; if none passed, its first step.
            $follow = @(Read-Steps (Join-Path $folder 'followup.jsonl'))
            $followPassing = @($follow | Where-Object { $_.passed })
            if ($followPassing.Count) { $targets += ($followPassing | Sort-Object target_rate | Select-Object -Last 1).run_id }
            elseif ($follow.Count) { $targets += $follow[0].run_id }
        }
        if (-not $targets.Count) { throw 'No step to check: no passing ladder step and no follow-up.' }
        Write-Step 'Waiting until the writers have stored everything (Kafka lag 0)'
        $null = Wait-LagBelow 1 600 'before the zero-loss check'
        $failed = 0
        foreach ($id in $targets) {
            $log = Join-Path $folder "k6-$id.log"
            if (-not (Test-Path -LiteralPath $log)) { throw "No k6 log for run $id in $folder." }
            Write-Host ''
            Write-Step "Run $id`: every ping k6 sent, looked up in Citus"
            $sql = "SELECT substring(vehicle_id from '[0-9]+`$')::int, sequence_number FROM pings WHERE vehicle_id LIKE 'vehicle-$id-%';"
            $rows = Invoke-Citus $sql
            $stored = Join-Path $folder "citus-$id.txt"
            [IO.File]::WriteAllLines($stored, [string[]]$rows, $utf8)
            $ErrorActionPreference = 'Continue'
            & $python $checker pairs --k6-log $log --stored $stored
            if ($LASTEXITCODE -ne 0) { $failed++ }
            $ErrorActionPreference = 'Stop'
        }
        if ($failed) { throw "Zero-loss check failed for $failed run(s)." }
    }
}
