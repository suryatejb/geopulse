<#
Drives one at-scale lakehouse session (upgrade 1) from the laptop, after
`terraform apply` in infra/terraform/aws/lakehouse. Nothing here creates or destroys
infrastructure; Terraform does that, and only after a reviewed plan.

Actions, in session order:
  Preflight   Before apply: signed in, EC2 vCPU quotas (on-demand and Spot), vCPUs
              already running, the current Spot price, and no lakehouse resources left
              from an earlier session.
  Verify      After apply: the machine is online in SSM, Spot or on-demand as planned,
              and the Athena workgroup enforces its per-query scan limit.
  Upload      Packs the current commit (git archive; uncommitted changes refused) and
              copies it to the session prefix's code/ folder.
  Build       Unpacks that archive on the machine and builds the images (remote.sh).
  Run         Runs streaming.lakehouse.main on the machine with -Arguments, for example
              -Name all -Arguments 'all --vehicles 15000 --days 7 --interval 5 --baseline-files 10000'
  Stop        Stops a running step (docker stop) if it runs far longer than planned.
  Fetch       Downloads the session's logs (with the result lines) to
              .geopulse/lakehouse/<session prefix>/ (git-ignored).
  RemoveData  Before destroy: deletes everything under the session prefix (tables, Athena
              results, code, logs). The data is regenerated each session (see
              infra/terraform/aws/lakehouse/storage.tf).
  Leftovers   After destroy: checks that no instance, disk, Spot request, VPC, role, Glue
              database, Athena workgroup or S3 object of this stack is left.

Commands reach the machine through AWS Systems Manager Run Command (no SSH, no inbound
port). The account ID is never printed or written to a file: the bucket name is built in
memory, and the commands sent to the machine leave it out (remote.sh works it out there).
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('Preflight', 'Verify', 'Upload', 'Build', 'Run', 'Stop', 'Fetch', 'RemoveData', 'Leftovers')]
    [string]$Action,

    [string]$Name = 'all',
    [string]$Arguments = '',
    [int]$TimeoutMinutes = 240,

    [string]$Region = 'us-east-1',
    [string]$InstanceType = 'm6i.4xlarge',
    [string]$AvailabilityZone = 'us-east-1f',
    [string]$BucketPrefix = 'geopulse-data',
    [string]$StackName = 'geopulse-lakehouse',
    [string]$Database = 'geopulse_lakehouse'
)

$ErrorActionPreference = 'Stop'
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$terraformDir = Join-Path $repoRoot 'infra\terraform\aws\lakehouse'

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

function Get-StackOutput {
    $json = & terraform "-chdir=$terraformDir" output -json
    if ($LASTEXITCODE -ne 0) {
        throw 'terraform output failed. Was the stack applied (terraform init -backend-config=../backend.hcl)?'
    }
    $outputs = ($json -join "`n") | ConvertFrom-Json
    if (-not $outputs.instance_id) {
        throw 'The lakehouse stack has no outputs: it is not applied.'
    }
    return [pscustomobject]@{
        InstanceId    = $outputs.instance_id.value
        SessionPrefix = $outputs.session_prefix.value
        Workgroup     = $outputs.athena_workgroup.value
        Database      = $outputs.lake_database.value
        Spot          = $outputs.spot.value
    }
}

function Write-Step {
    param([string]$Text)
    Write-Output ("[{0:HH:mm:ss} UTC] {1}" -f (Get-Date).ToUniversalTime(), $Text)
}

# Sends shell lines to the machine through SSM Run Command and waits for them to finish,
# printing the elapsed time every minute. Returns the command's output (SSM keeps the
# last 24,000 characters; remote.sh prints only result lines, and copies the full log to
# S3). The parameters go through a temporary file: Windows PowerShell 5.1 mangles quotes
# in JSON passed as a command-line argument.
function Invoke-Remote {
    param([string]$InstanceId, [string[]]$Lines, [int]$Minutes, [string]$Comment)
    $parameters = @{ commands = $Lines; executionTimeout = @([string]($Minutes * 60)) } | ConvertTo-Json -Compress
    $file = [System.IO.Path]::GetTempFileName()
    try {
        [System.IO.File]::WriteAllText($file, $parameters, (New-Object System.Text.UTF8Encoding $false))
        $commandId = Invoke-AwsCli -AwsArgs @(
            'ssm', 'send-command', '--instance-ids', $InstanceId,
            '--document-name', 'AWS-RunShellScript', '--comment', $Comment,
            '--parameters', "file://$file", '--query', 'Command.CommandId', '--output', 'text'
        )
    }
    finally {
        Remove-Item -LiteralPath $file -Force
    }
    $commandId = $commandId.Trim()
    $started = Get-Date
    Write-Step "sent '$Comment'; waiting (limit $Minutes min)"
    $status = 'Pending'
    $lastReport = 0
    while ($status -in @('Pending', 'InProgress', 'Delayed')) {
        Start-Sleep -Seconds 15
        $status = Invoke-AwsCli -AllowFailure -AwsArgs @(
            'ssm', 'get-command-invocation', '--command-id', $commandId, '--instance-id', $InstanceId,
            '--query', 'Status', '--output', 'text'
        )
        if (-not $status) {
            $status = 'Pending' # the invocation can take a few seconds to appear
        }
        $status = $status.Trim()
        $elapsed = [int]((Get-Date) - $started).TotalMinutes
        if ($elapsed -gt $lastReport) {
            $lastReport = $elapsed
            Write-Step "$Comment`: $status after $elapsed min"
        }
    }
    $invocation = (Invoke-AwsCli -AwsArgs @(
            'ssm', 'get-command-invocation', '--command-id', $commandId, '--instance-id', $InstanceId,
            '--output', 'json'
        )) | ConvertFrom-Json
    $minutes = [math]::Round(((Get-Date) - $started).TotalMinutes, 1)
    Write-Step "$Comment`: $status in $minutes min"
    if ($invocation.StandardOutputContent) {
        Write-Output $invocation.StandardOutputContent
    }
    if ($status -ne 'Success') {
        if ($invocation.StandardErrorContent) {
            Write-Output $invocation.StandardErrorContent
        }
        throw "'$Comment' ended with status $status."
    }
}

function Get-PrefixObjectCount {
    param([string]$Bucket, [string]$Prefix)
    $summary = Invoke-AwsCli -AwsArgs @('s3', 'ls', "s3://$Bucket/$Prefix/", '--recursive', '--summarize') -AllowFailure
    if ("$summary" -match 'Total Objects:\s*(\d+)') {
        return [int]$Matches[1]
    }
    return 0 # an empty or missing prefix lists nothing
}

switch ($Action) {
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
        $price = Invoke-AwsCli -AwsArgs @('ec2', 'describe-spot-price-history', '--instance-types', $InstanceType, '--availability-zone', $AvailabilityZone, '--product-descriptions', 'Linux/UNIX', '--start-time', (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'), '--query', 'SpotPriceHistory[0].SpotPrice', '--output', 'text')
        Write-Output "Spot price now, $InstanceType in $AvailabilityZone`: `$$price per hour"
        & $PSCommandPath -Action Leftovers -Region $Region -StackName $StackName -Database $Database -BucketPrefix $BucketPrefix
    }
    'Verify' {
        $stack = Get-StackOutput
        for ($i = 0; $i -lt 40; $i++) {
            $ping = Invoke-AwsCli -AllowFailure -AwsArgs @('ssm', 'describe-instance-information', '--filters', "Key=InstanceIds,Values=$($stack.InstanceId)", '--query', 'InstanceInformationList[0].PingStatus', '--output', 'text')
            if ("$ping".Trim() -eq 'Online') {
                break
            }
            Start-Sleep -Seconds 15
        }
        Write-Output "SSM agent: $("$ping".Trim())"
        $lifecycle = Invoke-AwsCli -AwsArgs @('ec2', 'describe-instances', '--instance-ids', $stack.InstanceId, '--query', 'Reservations[0].Instances[0].[InstanceType,InstanceLifecycle,State.Name]', '--output', 'text')
        Write-Output "Machine (type, lifecycle, state; lifecycle None means on-demand): $lifecycle"
        $limit = Invoke-AwsCli -AwsArgs @('athena', 'get-work-group', '--work-group', $stack.Workgroup, '--query', 'WorkGroup.Configuration.[BytesScannedCutoffPerQuery,EnforceWorkGroupConfiguration]', '--output', 'text')
        $parts = "$limit" -split '\s+'
        Write-Output ("Athena workgroup {0}: scan limit {1:N1} GB per query, enforced: {2}" -f $stack.Workgroup, ([double]$parts[0] / 1GB), $parts[1])
        if ("$ping".Trim() -ne 'Online') {
            throw 'The machine did not come online in SSM within 10 minutes.'
        }
    }
    'Upload' {
        $stack = Get-StackOutput
        $dirty = & git -C $repoRoot status --porcelain --untracked-files=no
        if ($dirty) {
            throw 'There are uncommitted changes; the machine must run a committed version. Commit first.'
        }
        $commit = (& git -C $repoRoot rev-parse --short=12 HEAD).Trim()
        $archive = Join-Path ([System.IO.Path]::GetTempPath()) "geopulse-$commit.tar.gz"
        # No line-ending conversion: the scripts must keep their LF endings on Linux.
        & git -C $repoRoot -c core.autocrlf=false archive --format=tar.gz -o $archive HEAD
        if ($LASTEXITCODE -ne 0) {
            throw 'git archive failed.'
        }
        try {
            $bucket = Get-DataBucket
            $null = Invoke-AwsCli -AwsArgs @('s3', 'cp', '--only-show-errors', $archive, "s3://$bucket/$($stack.SessionPrefix)/code/geopulse.tar.gz")
        }
        finally {
            Remove-Item -LiteralPath $archive -Force
        }
        Write-Step "uploaded commit $commit to $($stack.SessionPrefix)/code/"
    }
    'Build' {
        $stack = Get-StackOutput
        $lines = @(
            'set -euo pipefail',
            "export AWS_REGION=$Region",
            "bucket=$BucketPrefix-`$(aws sts get-caller-identity --query Account --output text)",
            "aws s3 cp --only-show-errors s3://`$bucket/$($stack.SessionPrefix)/code/geopulse.tar.gz /tmp/geopulse.tar.gz",
            'rm -rf /opt/geopulse && mkdir -p /opt/geopulse && tar -xzf /tmp/geopulse.tar.gz -C /opt/geopulse',
            'bash /opt/geopulse/infra/lakehouse/remote.sh build'
        )
        Invoke-Remote -InstanceId $stack.InstanceId -Lines $lines -Minutes 30 -Comment 'build images'
    }
    'Run' {
        if (-not $Arguments) {
            throw "Give -Arguments, for example 'all --vehicles 15000 --days 7 --interval 5 --baseline-files 10000'."
        }
        if ($Name -notmatch '^[a-z0-9-]{1,40}$' -or $Arguments -notmatch '^[a-z0-9 .-]+$') {
            throw 'Use only lower-case letters, digits, spaces, dots and hyphens in -Name and -Arguments.'
        }
        $stack = Get-StackOutput
        $line = "bash /opt/geopulse/infra/lakehouse/remote.sh run $Name $BucketPrefix $($stack.SessionPrefix) $($stack.Database) $($stack.Workgroup) $Region $Arguments"
        Invoke-Remote -InstanceId $stack.InstanceId -Lines @($line) -Minutes $TimeoutMinutes -Comment "run $Name"
    }
    'Stop' {
        $stack = Get-StackOutput
        $line = "docker stop --time 30 geopulse-lakehouse-$Name || true"
        Invoke-Remote -InstanceId $stack.InstanceId -Lines @($line) -Minutes 5 -Comment "stop $Name"
    }
    'Fetch' {
        $stack = Get-StackOutput
        $bucket = Get-DataBucket
        $target = Join-Path $repoRoot (".geopulse\lakehouse\" + ($stack.SessionPrefix -replace '/', '_'))
        $null = Invoke-AwsCli -AwsArgs @('s3', 'cp', '--only-show-errors', '--recursive', "s3://$bucket/$($stack.SessionPrefix)/logs/", $target)
        Write-Step "logs saved under .geopulse\lakehouse\"
        Get-ChildItem -LiteralPath $target | ForEach-Object { Write-Output ("  {0}  {1:N0} bytes" -f $_.Name, $_.Length) }
    }
    'RemoveData' {
        $stack = Get-StackOutput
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
        $spotRequests = Invoke-AwsCli -AwsArgs @('ec2', 'describe-spot-instance-requests', '--filters', 'Name=state,Values=open,active', "Name=launch.instance-type,Values=$InstanceType", '--query', 'length(SpotInstanceRequests)', '--output', 'text')
        $checks.Add([pscustomobject]@{ Check = "open Spot requests ($InstanceType)"; Left = [int]$spotRequests })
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
        $checks.Add([pscustomobject]@{ Check = 'S3 objects under lake/session-scale-* (tables, Athena results, logs)'; Left = $objects })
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
