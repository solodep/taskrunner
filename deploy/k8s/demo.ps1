param(
    [Parameter(Mandatory)][string]$Kubeconfig,
    [Parameter(Mandatory)][string]$Trace,
    [int]$Port = 18089
)
$ErrorActionPreference = 'Stop'
$Kubeconfig = (Resolve-Path -LiteralPath $Kubeconfig).Path
$Trace = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Trace)
if (Test-Path -LiteralPath $Trace) { throw "trace exists: $Trace" }
$traceDir = Split-Path -Parent $Trace
if ($traceDir -and !(Test-Path -LiteralPath $traceDir)) {
    New-Item -ItemType Directory -Force -Path $traceDir | Out-Null
}
$ctx = 'kind-coursework-taskrunner'
$base = "http://127.0.0.1:$Port"
$clock = [Diagnostics.Stopwatch]::StartNew()
$taskId = [guid]::NewGuid().ToString()
function K { & kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework @args; if ($LASTEXITCODE) { throw "kubectl $args failed" } }
function SQL([string]$query) {
    & kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework exec deploy/db -- psql -XAt -v ON_ERROR_STOP=1 -U runner -d tasks -c $query
    if ($LASTEXITCODE) { throw 'sql failed' }
}
function Note([string]$step, $data) {
    $entry = [ordered]@{utc=[DateTimeOffset]::UtcNow.ToString('o');ms=$clock.ElapsedMilliseconds;step=$step;task=$taskId;data=$data}
    $line = $entry | ConvertTo-Json -Depth 8 -Compress
    [IO.File]::AppendAllText($Trace, $line + [Environment]::NewLine)
    Write-Host $line
}
function ReadyWorkers {
    $set = (K get pods -l app=worker -o json | ConvertFrom-Json).items
    @($set | Where-Object {
        !$_.metadata.deletionTimestamp -and ($_.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' })
    } | ForEach-Object { $_.metadata.name })
}
function WaitOwner([int]$attempt) {
    $end = [datetime]::UtcNow.AddSeconds(55)
    # Удалять можно только действующего владельца. За время kubectl delete
    # вторая попытка уже может завершиться, поэтому ее ищем в журнале.
    $query = if ($attempt -eq 1) {
        "SELECT CASE WHEN status='running' AND attempt=1 THEN split_part(worker_id,'/',1) WHEN status<>'queued' THEN 'missed!' END FROM tasks WHERE id='$taskId'"
    } else {
        "SELECT split_part(worker_id,'/',1) FROM task_events WHERE task_id='$taskId' AND event_type='claimed' AND attempt=$attempt"
    }
    do {
        $name = ((SQL $query) -join "`n").Trim()
        if ($name -eq 'missed!') { throw 'first attempt is no longer running' }
        if ($name) {
            if ($name -cnotmatch '^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') { throw "bad owner for attempt $attempt" }
            return $name
        }
        Start-Sleep -Milliseconds 250
    } while ([datetime]::UtcNow -lt $end)
    throw "timeout waiting for attempt $attempt"
}

$before = @(ReadyWorkers)
if ($before.Count -ne 3) { throw "need 3 ready workers" }
# Проверяем, что локальный порт свободен, чтобы не постучаться в чужой процесс.
$probe = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,$Port)
$probe.Start(); $probe.Stop()
$kubeArg = if ($PSVersionTable.PSVersion.Major -lt 7) { '"' + $Kubeconfig + '"' } else { $Kubeconfig }
$forward = Start-Process -FilePath (Get-Command kubectl).Source -ArgumentList @('--kubeconfig', $kubeArg, '--context', $ctx, '-n', 'coursework', 'port-forward', '--address', '127.0.0.1', 'svc/api', ("${Port}:8080")) -WindowStyle Hidden -PassThru
try {
    $ready = $false
    for ($i=0; $i -lt 40; $i++) {
        if ($forward.HasExited) { throw 'port-forward exited' }
        try { $ready = (Invoke-RestMethod "$base/readyz" -TimeoutSec 2).status -eq 'ready' } catch {}
        if ($ready) { break }
        Start-Sleep -Milliseconds 250
    }
    if (!$ready) { throw 'api not ready' }
    Note 'ready' @{workers=$before;context=$ctx}
    $body = @{id=$taskId;dataset_id='orders-demo';dataset_version='v1'} | ConvertTo-Json
    $posted = Invoke-WebRequest -UseBasicParsing -Method Post -Uri "$base/tasks" -ContentType application/json -Body $body
    if ($posted.StatusCode -ne 201) { throw 'want HTTP 201' }
    Note 'created' @{http=[int]$posted.StatusCode}
    $old = WaitOwner 1
    if ($before -notcontains $old) { throw "bad owner $old" }
    Note 'first_owner' @{pod=$old;attempt=1}
    K delete pod $old --wait=true --timeout=40s
    Note 'owner_removed' @{pod=$old}
    $new = WaitOwner 2
    if ($new -eq $old) { throw 'same owner' }
    Note 'reissued' @{pod=$new;attempt=2}
    $end = [datetime]::UtcNow.AddSeconds(55)
    $answer = $null
    do {
        try {
            $answer = Invoke-RestMethod "$base/tasks/$taskId" -TimeoutSec 3
            if ($answer.status -eq 'completed') { break }
        } catch {}
        Start-Sleep -Milliseconds 300
    } while ([datetime]::UtcNow -lt $end)
    if ($null -eq $answer -or $answer.id -ne $taskId -or $answer.status -ne 'completed' -or $answer.attempt -ne 2 -or $answer.result.count -ne 3 -or $answer.result.total_kopecks -ne 12500) { throw 'bad result' }
    Note 'completed' $answer
    K rollout status deploy/worker --timeout=60s
    $after = @(ReadyWorkers)
    $rows = SQL "SELECT count(*) FROM results WHERE task_id='$taskId' AND accepted_attempt=2"
    $events = @(SQL "SELECT event_type||' '||attempt||' '||coalesce(split_part(worker_id,'/',1),'') FROM task_events WHERE task_id='$taskId' ORDER BY event_id")
    if ($rows -ne '1' -or $after.Count -ne 3 -or $after -contains $old -or @($events -match '^completed ').Count -ne 1 -or @($events -match '^claimed ').Count -ne 2) { throw 'audit failed' }
    Note 'verified' @{rows=[int]$rows;workers=$after;events=$events}
} finally {
    if (!$forward.HasExited) { $forward.Kill(); $forward.WaitForExit() }
}
