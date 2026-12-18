<#
Drives one at-scale lakehouse session (upgrade 1) from the laptop. Nothing here creates
or destroys infrastructure; Terraform (infra/terraform/aws/lakehouse) does that, and
only after a reviewed plan. The machine runs the session by itself (see instance.tf
there); this script prepares the code, watches, and checks.

Actions, in session order:
  Package     Before plan: packs the current commit (git archive; uncommitted changes
              refused) into .geopulse/lakehouse/code/geopulse.tar.gz (git-ignored) and
              prints its SHA-256. Terraform uploads it, and the plan shows the same
              SHA-256 as the output code_sha256.
  Preflight   Before plan: signed in, EC2 vCPU quotas (on-demand and Spot), vCPUs
              already running, no lakehouse resources left from an earlier session, and
              up to three candidates (machine type, zone), ranked by AWS's Spot placement
              score (1-10, how likely a Spot request is to succeed), then by the current
              Spot price, spread over different types and zones. Saved to
              .geopulse/lakehouse/candidates.json (git-ignored).
  Plan        Plans one candidate (-Candidate 1, 2 or 3) into tfplan-candidate<n> and
              prints the summary; the full plan goes to .geopulse/lakehouse/launch/.
  Launch      After the first candidate's plan is approved: applies it. Only if AWS has
              no capacity for it (InsufficientInstanceCapacity, nothing created), plans
              the next candidate, checks that the plan creates the machine and changes
              nothing else, and applies it; stops after the third. Any other error stops
              at once.
  Verify      After apply: which type, zone and Spot or on-demand, that the machine
              terminates when it shuts down, and that the Athena workgroup enforces its
              per-query scan limit.
  Watch       While the machine works: its state, and status.json and the result lines
              it writes to S3 every two minutes.
  SsmTest     Optional, while the machine runs: sends "echo hello" through Systems
              Manager Run Command, to check whether debugging access works.
  Terminate   Only if a run goes far longer than planned, after approval: terminates
              the machine now and waits until it is gone.
  Fetch       Downloads the session's logs and status files to
              .geopulse/lakehouse/<session prefix>/ (git-ignored).
  RemoveData  Before destroy: refuses while the machine still exists, then deletes
              everything under the session prefix (tables, Athena results, code, logs).
              The data is regenerated each session (see storage.tf).
  Leftovers   After destroy: checks that no instance, disk, Spot request, launch
              template, VPC, role, Glue database, Athena workgroup or S3 object of this
              stack is left.

The account ID is never written to a file: the bucket name is built in memory, and
every line printed from the machine's files passes through Hide-AccountId.
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('Package', 'Preflight', 'Plan', 'Launch', 'Verify', 'Watch', 'SsmTest', 'Terminate', 'Fetch', 'RemoveData', 'Leftovers')]
    [string]$Action,

    [ValidateRange(1, 3)]
    [int]$Candidate = 1,

    [string]$Region = 'us-east-1',
    # Keep in step with the instance_type and availability_zones checks in variables.tf.
    # Five types, so Preflight asks for at most five placement-score configurations
    # (AWS limits how many different ones an account may ask for in 24 hours).
    [string[]]$InstanceTypes = @('m6i.4xlarge', 'm6a.4xlarge', 'm7i.4xlarge', 'm7a.4xlarge', 'm5.4xlarge'),
    [double]$MaxPricePerHour = 0.80,
    [string[]]$AvailabilityZones = @('us-east-1a', 'us-east-1b', 'us-east-1c', 'us-east-1d', 'us-east-1f'),
    [string]$BucketPrefix = 'geopulse-data',
    [string]$StackName = 'geopulse-lakehouse',
    [string]$Database = 'geopulse_lakehouse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$terraformDir = Join-Path $repoRoot 'infra\terraform\aws\lakehouse'
$codeDir = Join-Path $repoRoot '.geopulse\lakehouse\code'
$candidatesFile = Join-Path $repoRoot '.geopulse\lakehouse\candidates.json'
$launchDir = Join-Path $repoRoot '.geopulse\lakehouse\launch'

# Runs the AWS CLI and returns its output; with -AllowFailure, returns $null instead of
# throwing (used for "not found" checks). Windows PowerShell 5.1 turns a native
# program's error output into a terminating error when ErrorActionPreference is Stop,
# so it is relaxed for the call.
function Invoke-AwsCli {
    param([string[]]$AwsArgs, [switch]$AllowFailure)
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $output = & aws @AwsArgs --region $Region 2>$null
        $code = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previous
    }
    if ($code -ne 0) {
        if ($AllowFailure) {
            return $null
        }
        throw "aws $($AwsArgs[0]) $($AwsArgs[1]) failed (exit $code). If the AWS session has expired, run 'aws login' and try again."
    }
    return ($output -join "`n")
}

function Get-DataBucket {
    $account = Invoke-AwsCli -AwsArgs @('sts', 'get-caller-identity', '--query', 'Account', '--output', 'text')
    return "$BucketPrefix-$($account.Trim())"
}

# Any 12-digit number (an account ID) in text read from the machine's files.
function Hide-AccountId {
    param([string]$Text)
    return ($Text -replace '\b\d{12}\b', '<account>')
}

function Get-StackOutput {
    $json = & terraform "-chdir=$terraformDir" output -json
    if ($LASTEXITCODE -ne 0) {
        throw 'terraform output failed. Was the stack applied (terraform init -backend-config=../backend.hcl)?'
    }
    $outputs = ($json -join "`n") | ConvertFrom-Json
    if (-not $outputs.session_prefix) {
        throw 'The lakehouse stack has no outputs: it is not applied.'
    }
    return [pscustomobject]@{
        InstanceId    = $outputs.instance_id.value # $null if no machine was created
        SessionPrefix = $outputs.session_prefix.value
        Workgroup     = $outputs.athena_workgroup.value
        Database      = $outputs.lake_database.value
        Spot          = $outputs.spot.value
    }
}

# The machine's state (pending, running, shutting-down, terminated...), or 'none'.
function Get-MachineState {
    param([string]$InstanceId)
    if (-not $InstanceId) {
        return 'none'
    }
    $state = Invoke-AwsCli -AllowFailure -AwsArgs @('ec2', 'describe-instances', '--instance-ids', $InstanceId, '--query', 'Reservations[0].Instances[0].State.Name', '--output', 'text')
    if (-not $state) {
        return 'terminated' # AWS forgets terminated machines after about an hour
    }
    return $state.Trim()
}

# Reads one file under the session prefix into memory (nothing is written to disk).
function Read-SessionFile {
    param([string]$Bucket, [string]$Key)
    return Invoke-AwsCli -AllowFailure -AwsArgs @('s3', 'cp', '--only-show-errors', "s3://$Bucket/$Key", '-')
}

function Write-Step {
    param([string]$Text)
    Write-Output ("[{0:HH:mm:ss} UTC] {1}" -f (Get-Date).ToUniversalTime(), $Text)
}

function Get-PrefixObjectCount {
    param([string]$Bucket, [string]$Prefix)
    $summary = Invoke-AwsCli -AwsArgs @('s3', 'ls', "s3://$Bucket/$Prefix/", '--recursive', '--summarize') -AllowFailure
    if ("$summary" -match 'Total Objects:\s*(\d+)') {
        return [int]$Matches[1]
    }
    return 0 # an empty or missing prefix lists nothing
}

# Runs terraform in the stack's folder and returns its exit code and output. With
# -Log, the output is also saved there (plans contain the account ID inside ARNs, so
# only under the git-ignored .geopulse folder).
function Invoke-Terraform {
    param([string[]]$TfArgs, [string]$Log)
    $info = New-Object System.Diagnostics.ProcessStartInfo
    $info.FileName = (Get-Command terraform).Source
    $quoted = foreach ($arg in @("-chdir=$terraformDir") + $TfArgs) {
        if ($arg -match '\s') { '"' + $arg + '"' } else { $arg }
    }
    $info.Arguments = $quoted -join ' '
    $info.UseShellExecute = $false
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $process = [System.Diagnostics.Process]::Start($info)
    $stdout = $process.StandardOutput.ReadToEndAsync()
    $stderr = $process.StandardError.ReadToEnd()
    $process.WaitForExit()
    $text = $stdout.Result + $stderr
    if ($Log) {
        $null = New-Item -ItemType Directory -Force -Path (Split-Path $Log)
        [System.IO.File]::WriteAllText($Log, $text, (New-Object System.Text.UTF8Encoding $false))
    }
    return [pscustomobject]@{ ExitCode = $process.ExitCode; Text = $text }
}

function Get-CandidateList {
    if (-not (Test-Path -LiteralPath $candidatesFile)) {
        throw 'No candidates yet: run -Action Preflight first.'
    }
    return @(Get-Content -LiteralPath $candidatesFile -Raw | ConvertFrom-Json)
}

# Plans candidate <n> into tfplan-candidate<n> and prints the summary.
function Invoke-CandidatePlan {
    param([int]$Number)
    $candidates = Get-CandidateList
    if ($Number -gt $candidates.Count) {
        throw "There is no candidate $Number."
    }
    $chosen = $candidates[$Number - 1]
    $plan = Invoke-Terraform -Log (Join-Path $launchDir "plan-candidate$Number.txt") -TfArgs @(
        'plan', '-no-color', '-input=false',
        "-var=instance_type=$($chosen.Type)", "-var=availability_zone=$($chosen.Zone)",
        "-out=tfplan-candidate$Number"
    )
    if ($plan.ExitCode -ne 0) {
        Write-Output (Hide-AccountId (($plan.Text -split "`n" | Select-String -Pattern 'Error' -Context 0, 3) -join "`n"))
        throw "terraform plan for candidate $Number failed."
    }
    Write-Step "candidate $Number ($($chosen.Type) in $($chosen.Zone)) planned into tfplan-candidate$Number"
    $plan.Text -split "`n" | Where-Object { $_ -match '^Plan:|will be created|will be destroyed|updated in-place|must be replaced' } |
        ForEach-Object { Write-Output (Hide-AccountId $_.Trim()) }
}

switch ($Action) {
    'Package' {
        $dirty = & git -C $repoRoot status --porcelain --untracked-files=no
        if ($dirty) {
            throw 'There are uncommitted changes; the machine must run a committed version. Commit first.'
        }
        $commit = (& git -C $repoRoot rev-parse --short=12 HEAD).Trim()
        $null = New-Item -ItemType Directory -Force -Path $codeDir
        $archive = Join-Path $codeDir 'geopulse.tar.gz'
        # No line-ending conversion: the scripts must keep their LF endings on Linux.
        & git -C $repoRoot -c core.autocrlf=false archive --format=tar.gz -o $archive HEAD
        if ($LASTEXITCODE -ne 0) {
            throw 'git archive failed.'
        }
        Set-Content -LiteralPath (Join-Path $codeDir 'commit.txt') -Value $commit -Encoding ascii
        $hash = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
        Write-Step "packed commit $commit"
        Write-Output "SHA-256: $hash (the plan's code_sha256 must show the same)"
    }
    'Preflight' {
        $null = Get-DataBucket
        Write-Step 'AWS CLI is signed in'
        $onDemand = Invoke-AwsCli -AwsArgs @('service-quotas', 'get-service-quota', '--service-code', 'ec2', '--quota-code', 'L-1216C47A', '--query', 'Quota.Value', '--output', 'text')
        $spot = Invoke-AwsCli -AwsArgs @('service-quotas', 'get-service-quota', '--service-code', 'ec2', '--quota-code', 'L-34B43A08', '--query', 'Quota.Value', '--output', 'text')
        Write-Output "vCPU quota, on-demand standard instances: $onDemand"
        Write-Output "vCPU quota, Spot standard instances:      $spot"
        $running = Invoke-AwsCli -AwsArgs @('ec2', 'describe-instances', '--filters', 'Name=instance-state-name,Values=pending,running', '--query', 'Reservations[].Instances[].CpuOptions.[CoreCount,ThreadsPerCore]', '--output', 'text')
        $vcpus = 0
        foreach ($line in @("$running" -split "`n" | Where-Object { $_.Trim() })) {
            $parts = $line -split '\s+'
            $vcpus += [int]$parts[0] * [int]$parts[1]
        }
        Write-Output "vCPUs already running in $Region`: $vcpus (this stack adds 16)"
        & $PSCommandPath -Action Leftovers -Region $Region -StackName $StackName -Database $Database -BucketPrefix $BucketPrefix

        # Placement scores name zones by ID (use1-az5); the plan needs names (us-east-1f).
        $zoneNames = @{}
        foreach ($line in @((Invoke-AwsCli -AwsArgs @('ec2', 'describe-availability-zones', '--query', 'AvailabilityZones[].[ZoneId,ZoneName]', '--output', 'text')) -split "`n" | Where-Object { $_.Trim() })) {
            $parts = $line -split '\s+'
            $zoneNames[$parts[0]] = $parts[1]
        }
        $scores = @{}
        $scored = $true
        foreach ($type in $InstanceTypes) {
            $result = Invoke-AwsCli -AllowFailure -AwsArgs @('ec2', 'get-spot-placement-scores', '--instance-types', $type, '--target-capacity', '1', '--single-availability-zone', '--region-names', $Region, '--query', 'SpotPlacementScores[].[AvailabilityZoneId,Score]', '--output', 'text')
            if ($null -eq $result) {
                $scored = $false
                continue
            }
            foreach ($line in @($result -split "`n" | Where-Object { $_.Trim() })) {
                $parts = $line -split '\s+'
                $scores["$type|$($zoneNames[$parts[0]])"] = [int]$parts[1]
            }
        }
        if (-not $scored) {
            Write-Output 'Some placement scores were not available (AWS limits how many different requests an account makes in 24 hours); those pools rank by price only.'
        }
        $priceArgs = @('ec2', 'describe-spot-price-history', '--product-descriptions', 'Linux/UNIX', '--start-time', (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'), '--query', 'SpotPriceHistory[].[AvailabilityZone,InstanceType,SpotPrice]', '--output', 'text', '--instance-types') + $InstanceTypes
        $pools = foreach ($line in @((Invoke-AwsCli -AwsArgs $priceArgs) -split "`n" | Where-Object { $_.Trim() })) {
            $parts = $line -split '\s+'
            $price = [double]$parts[2]
            if ($AvailabilityZones -contains $parts[0] -and $price -le $MaxPricePerHour) {
                $score = $scores["$($parts[1])|$($parts[0])"]
                [pscustomobject]@{ Type = $parts[1]; Zone = $parts[0]; Score = $(if ($null -eq $score) { 0 } else { $score }); DollarsPerHour = $price }
            }
        }
        $pools = @($pools | Group-Object Type, Zone | ForEach-Object { $_.Group[0] } | Sort-Object @{ Expression = 'Score'; Descending = $true }, DollarsPerHour)
        if ($pools.Count -eq 0) {
            throw "No allowed type and zone has a Spot price at or below `$$MaxPricePerHour an hour."
        }
        # Up to three candidates: best first, then the best with a type and a zone not used
        # yet, then (if needed) the best in a zone not used yet, then the best left.
        $picked = New-Object System.Collections.Generic.List[object]
        $rules = @(
            { param($p) ($picked | Where-Object { $_.Type -eq $p.Type -or $_.Zone -eq $p.Zone }).Count -eq 0 },
            { param($p) ($picked | Where-Object { $_.Zone -eq $p.Zone }).Count -eq 0 },
            { param($p) ($picked | Where-Object { $_.Type -eq $p.Type -and $_.Zone -eq $p.Zone }).Count -eq 0 }
        )
        foreach ($rule in $rules) {
            foreach ($pool in $pools) {
                if ($picked.Count -ge 3) { break }
                if (& $rule $pool) { $picked.Add($pool) }
            }
        }
        $ranked = for ($i = 0; $i -lt $picked.Count; $i++) {
            [pscustomobject]@{ Candidate = $i + 1; Type = $picked[$i].Type; Zone = $picked[$i].Zone; Score = $picked[$i].Score; DollarsPerHour = $picked[$i].DollarsPerHour }
        }
        $null = New-Item -ItemType Directory -Force -Path (Split-Path $candidatesFile)
        [System.IO.File]::WriteAllText($candidatesFile, (ConvertTo-Json @($ranked)), (New-Object System.Text.UTF8Encoding $false))
        Write-Output "Spot pools at or below `$$MaxPricePerHour an hour: $($pools.Count). Candidates (score 1-10: higher = more likely to get capacity):"
        $ranked | Format-Table -AutoSize | Out-String -Width 200 | Write-Output
    }
    'Plan' {
        Invoke-CandidatePlan -Number $Candidate
    }
    'Launch' {
        $candidates = Get-CandidateList
        if (-not (Test-Path -LiteralPath (Join-Path $terraformDir 'tfplan-candidate1'))) {
            throw 'Plan and review candidate 1 first (-Action Plan -Candidate 1).'
        }
        $last = [Math]::Min(3, $candidates.Count)
        for ($n = 1; $n -le $last; $n++) {
            $chosen = $candidates[$n - 1]
            if ($n -gt 1) {
                Invoke-CandidatePlan -Number $n
                # The approval covers only a new machine: check the plan changes nothing else.
                $json = Invoke-Terraform -TfArgs @('show', '-json', "tfplan-candidate$n")
                if ($json.ExitCode -ne 0) {
                    throw "terraform show for candidate $n failed."
                }
                $changes = @(($json.Text | ConvertFrom-Json).resource_changes | Where-Object {
                        $_.mode -eq 'managed' -and ($_.change.actions -join ',') -ne 'no-op'
                    })
                $other = @($changes | Where-Object { $_.address -ne 'aws_instance.machine' -or ($_.change.actions -join ',') -ne 'create' })
                if ($changes.Count -ne 1 -or $other.Count -ne 0) {
                    $list = ($changes | ForEach-Object { "$($_.address) ($($_.change.actions -join ','))" }) -join '; '
                    throw "Stopped: the plan for candidate $n would change more than creating the machine: $list"
                }
            }
            Write-Step "applying candidate $n`: $($chosen.Type) in $($chosen.Zone) (Spot price `$$($chosen.DollarsPerHour), score $($chosen.Score))"
            $apply = Invoke-Terraform -Log (Join-Path $launchDir "apply-candidate$n.txt") -TfArgs @('apply', '-no-color', '-input=false', "tfplan-candidate$n")
            if ($apply.ExitCode -eq 0) {
                Write-Step "machine started: candidate $n, $($chosen.Type) in $($chosen.Zone)"
                return
            }
            $errors = Hide-AccountId ((($apply.Text -split "`n") | Where-Object { $_ -match 'Error' }) -join "`n")
            Write-Output $errors
            $state = Invoke-Terraform -TfArgs @('state', 'list')
            $noCapacity = $apply.Text -match 'InsufficientInstanceCapacity|no Spot capacity available'
            if (-not $noCapacity -or $state.Text -match 'aws_instance\.machine') {
                throw "Stopped: candidate $n failed for a reason other than missing capacity (or a machine was created). Nothing more is tried."
            }
            Write-Step "candidate $n`: AWS has no capacity; nothing was created"
        }
        throw "None of the $last candidates got Spot capacity. Stopped; the rest of the stack is still there."
    }
    'Verify' {
        $stack = Get-StackOutput
        if (-not $stack.InstanceId) {
            throw 'The stack has no machine.'
        }
        $machine = Invoke-AwsCli -AwsArgs @('ec2', 'describe-instances', '--instance-ids', $stack.InstanceId, '--query', 'Reservations[0].Instances[0].[InstanceType,Placement.AvailabilityZone,InstanceLifecycle,State.Name]', '--output', 'text')
        Write-Output "Machine (type, zone, lifecycle, state; lifecycle None means on-demand): $machine"
        $shutdown = Invoke-AwsCli -AwsArgs @('ec2', 'describe-instance-attribute', '--instance-id', $stack.InstanceId, '--attribute', 'instanceInitiatedShutdownBehavior', '--query', 'InstanceInitiatedShutdownBehavior.Value', '--output', 'text')
        Write-Output "When it shuts itself down, it will: $($shutdown.Trim())"
        $limit = Invoke-AwsCli -AwsArgs @('athena', 'get-work-group', '--work-group', $stack.Workgroup, '--query', 'WorkGroup.Configuration.[BytesScannedCutoffPerQuery,EnforceWorkGroupConfiguration]', '--output', 'text')
        $parts = "$limit" -split '\s+'
        Write-Output ("Athena workgroup {0}: scan limit {1:N1} GB per query, enforced: {2}" -f $stack.Workgroup, ([double]$parts[0] / 1GB), $parts[1])
        if ($shutdown.Trim() -ne 'terminate') {
            throw 'The machine would only stop, not terminate, when it shuts down.'
        }
    }
    'Watch' {
        $stack = Get-StackOutput
        $bucket = Get-DataBucket
        Write-Step "machine: $(Get-MachineState -InstanceId $stack.InstanceId)"
        $status = Read-SessionFile -Bucket $bucket -Key "$($stack.SessionPrefix)/status/status.json"
        if (-not $status) {
            Write-Output 'No status.json yet (the machine writes it once the code is checked, a few minutes after it starts).'
            $start = Read-SessionFile -Bucket $bucket -Key "$($stack.SessionPrefix)/status/start.log"
            if ($start) {
                Write-Output '--- last lines of the start-up log ---'
                Write-Output (Hide-AccountId ((@($start -split "`n") | Select-Object -Last 10) -join "`n"))
            }
            return
        }
        Write-Output (Hide-AccountId $status)
        $log = Read-SessionFile -Bucket $bucket -Key "$($stack.SessionPrefix)/status/all.log"
        if ($log) {
            $lines = @($log -split "`n")
            $results = @($lines | Where-Object { $_.StartsWith('{"kind"') })
            Write-Output "--- result lines so far: $($results.Count); the last 5 ---"
            $results | Select-Object -Last 5 | ForEach-Object { Write-Output (Hide-AccountId $_) }
            Write-Output '--- last 5 log lines ---'
            $lines | Where-Object { $_ -notmatch '^\s+at ' } | Select-Object -Last 5 | ForEach-Object { Write-Output (Hide-AccountId $_) }
        }
        else {
            $session = Read-SessionFile -Bucket $bucket -Key "$($stack.SessionPrefix)/status/session.log"
            if ($session) {
                Write-Output '--- last lines of the session log ---'
                Write-Output (Hide-AccountId ((@($session -split "`n") | Select-Object -Last 10) -join "`n"))
            }
        }
    }
    'SsmTest' {
        $stack = Get-StackOutput
        if ((Get-MachineState -InstanceId $stack.InstanceId) -ne 'running') {
            throw 'The machine is not running.'
        }
        $ping = Invoke-AwsCli -AllowFailure -AwsArgs @('ssm', 'describe-instance-information', '--filters', "Key=InstanceIds,Values=$($stack.InstanceId)", '--query', 'InstanceInformationList[0].PingStatus', '--output', 'text')
        Write-Output "SSM agent: $("$ping".Trim())"
        # The parameters go through a temporary file: Windows PowerShell 5.1 mangles
        # quotes in JSON passed as a command-line argument.
        $file = [System.IO.Path]::GetTempFileName()
        try {
            [System.IO.File]::WriteAllText($file, '{"commands":["echo hello"]}', (New-Object System.Text.UTF8Encoding $false))
            $commandId = (Invoke-AwsCli -AwsArgs @(
                    'ssm', 'send-command', '--instance-ids', $stack.InstanceId,
                    '--document-name', 'AWS-RunShellScript', '--comment', 'ssm test',
                    '--parameters', "file://$file", '--query', 'Command.CommandId', '--output', 'text'
                )).Trim()
        }
        finally {
            Remove-Item -LiteralPath $file -Force
        }
        $result = $null
        for ($i = 0; $i -lt 12; $i++) {
            Start-Sleep -Seconds 10
            $result = Invoke-AwsCli -AllowFailure -AwsArgs @('ssm', 'get-command-invocation', '--command-id', $commandId, '--instance-id', $stack.InstanceId, '--query', '[Status,StatusDetails,ResponseCode,StandardOutputContent]', '--output', 'text')
            if ($result -and ($result -notmatch '^(Pending|InProgress|Delayed)')) {
                break
            }
        }
        Write-Output "Run Command (status, details, response code, output): $("$result".Trim())"
    }
    'Terminate' {
        $stack = Get-StackOutput
        if ((Get-MachineState -InstanceId $stack.InstanceId) -in @('none', 'terminated')) {
            Write-Step 'no machine to terminate'
            return
        }
        $null = Invoke-AwsCli -AwsArgs @('ec2', 'terminate-instances', '--instance-ids', $stack.InstanceId)
        Write-Step 'terminating; waiting until it is gone'
        $null = Invoke-AwsCli -AwsArgs @('ec2', 'wait', 'instance-terminated', '--instance-ids', $stack.InstanceId)
        Write-Step 'machine terminated'
    }
    'Fetch' {
        $stack = Get-StackOutput
        $bucket = Get-DataBucket
        $target = Join-Path $repoRoot (".geopulse\lakehouse\" + ($stack.SessionPrefix -replace '/', '_'))
        foreach ($folder in @('logs', 'status')) {
            $null = Invoke-AwsCli -AwsArgs @('s3', 'cp', '--only-show-errors', '--recursive', "s3://$bucket/$($stack.SessionPrefix)/$folder/", (Join-Path $target $folder))
        }
        Write-Step 'logs and status files saved under .geopulse\lakehouse\ (they may contain the account ID: redact before using any of it)'
        Get-ChildItem -LiteralPath $target -Recurse -File | ForEach-Object { Write-Output ("  {0}\{1}  {2:N0} bytes" -f $_.Directory.Name, $_.Name, $_.Length) }
    }
    'RemoveData' {
        $stack = Get-StackOutput
        $state = Get-MachineState -InstanceId $stack.InstanceId
        if ($state -notin @('none', 'terminated')) {
            throw "The machine is still $state. Wait for it to finish (Watch), or Terminate it after approval."
        }
        $bucket = Get-DataBucket
        $before = Get-PrefixObjectCount -Bucket $bucket -Prefix $stack.SessionPrefix
        $null = Invoke-AwsCli -AwsArgs @('s3', 'rm', '--only-show-errors', '--recursive', "s3://$bucket/$($stack.SessionPrefix)/")
        $after = Get-PrefixObjectCount -Bucket $bucket -Prefix $stack.SessionPrefix
        Write-Step "$($stack.SessionPrefix)/: $before objects before, $after after"
        if ($after -ne 0) {
            throw 'Some objects are still there.'
        }
    }
    'Leftovers' {
        $bucket = Get-DataBucket
        $checks = New-Object System.Collections.Generic.List[object]
        $instances = Invoke-AwsCli -AwsArgs @('ec2', 'describe-instances', '--filters', "Name=tag:Name,Values=$StackName", 'Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down', '--query', 'length(Reservations[].Instances[])', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'EC2 instances'; Left = [int]$instances })
        $volumes = Invoke-AwsCli -AwsArgs @('ec2', 'describe-volumes', '--filters', "Name=tag:Name,Values=$StackName", '--query', 'length(Volumes)', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'EBS volumes'; Left = [int]$volumes })
        $spotRequests = Invoke-AwsCli -AwsArgs @('ec2', 'describe-spot-instance-requests', '--filters', 'Name=state,Values=open,active', '--query', 'length(SpotInstanceRequests)', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'open Spot requests (any)'; Left = [int]$spotRequests })
        $templates = Invoke-AwsCli -AwsArgs @('ec2', 'describe-launch-templates', '--filters', "Name=launch-template-name,Values=$StackName", '--query', 'length(LaunchTemplates)', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'launch templates'; Left = [int]$templates })
        $vpcs = Invoke-AwsCli -AwsArgs @('ec2', 'describe-vpcs', '--filters', "Name=tag:Name,Values=$StackName", '--query', 'length(Vpcs)', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'VPCs'; Left = [int]$vpcs })
        $role = Invoke-AwsCli -AllowFailure -AwsArgs @('iam', 'get-role', '--role-name', $StackName, '--query', 'Role.RoleName', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'IAM role'; Left = [int][bool]$role })
        $glue = Invoke-AwsCli -AllowFailure -AwsArgs @('glue', 'get-database', '--name', $Database, '--query', 'Database.Name', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'Glue database (and its tables)'; Left = [int][bool]$glue })
        $workgroup = Invoke-AwsCli -AllowFailure -AwsArgs @('athena', 'get-work-group', '--work-group', $StackName, '--query', 'WorkGroup.Name', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = 'Athena workgroup'; Left = [int][bool]$workgroup })
        # Every session prefix of this stack, including Athena results under it.
        $listing = Invoke-AwsCli -AllowFailure -AwsArgs @('s3', 'ls', "s3://$bucket/lake/")
        $objects = 0
        foreach ($match in [regex]::Matches("$listing", 'PRE (session-scale-[0-9a-f]+)/')) {
            $objects += Get-PrefixObjectCount -Bucket $bucket -Prefix "lake/$($match.Groups[1].Value)"
        }
        $checks.Add([pscustomobject]@{ Check = 'S3 objects under lake/session-scale-* (tables, Athena results, code, logs)'; Left = $objects })
        $checks | Format-Table -AutoSize | Out-String -Width 200 | Write-Output
        $left = @($checks | Where-Object { $_.Left -ne 0 }).Count
        if ($left -eq 0) {
            Write-Step 'nothing left'
        }
        else {
            Write-Step "$left kinds of resources are left (see above)"
        }
    }
}
