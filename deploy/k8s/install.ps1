param(
    [Parameter(Mandatory)][string]$Kubeconfig,
    [string]$Kind = 'kind',
    [string]$DbPassword = $env:TASKRUNNER_DB_PASSWORD,
    [switch]$UseLocalImages
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path "$PSScriptRoot/../..").Path
$Kubeconfig = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Kubeconfig)
$kubeDir = Split-Path -Parent $Kubeconfig
if ($kubeDir -and !(Test-Path -LiteralPath $kubeDir)) {
    New-Item -ItemType Directory -Force -Path $kubeDir | Out-Null
}
$name = 'coursework-taskrunner'
$ctx = "kind-$name"
$node = "$name-control-plane"
function Check([string]$step) { if ($LASTEXITCODE -ne 0) { throw "$step failed ($LASTEXITCODE)" } }
function K { & kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework @args; Check 'kubectl' }

$clusters = & $Kind get clusters
Check 'kind get clusters'
if ($clusters -notcontains $name) {
    & $Kind create cluster --name $name --kubeconfig $Kubeconfig --wait 180s
    Check 'create cluster'
} else {
    $running = (docker inspect -f '{{.State.Running}}' $node)
    Check 'inspect kind node'
    if ($running.Trim() -ne 'true') {
        docker start $node | Out-Null
        Check 'start kind node'
    }
    $portsJson = (docker inspect -f '{{json .NetworkSettings.Ports}}' $node)
    Check 'inspect kind api port'
    $ports = $portsJson | ConvertFrom-Json
    if (!($ports.'6443/tcp' | Where-Object { $_.HostPort })) {
        throw "no host port for 6443/tcp on $node; recreate: $Kind delete cluster --name $name"
    }
    & $Kind export kubeconfig --name $name --kubeconfig $Kubeconfig
    Check 'export kubeconfig'
}
if (!$UseLocalImages) {
    docker build --provenance=false -t coursework-taskrunner:local $root
    Check 'docker build'
    $pgImage = (docker image ls -q postgres:16-alpine)
    Check 'postgres image check'
    if (!$pgImage) { docker pull postgres:16-alpine; Check 'postgres image' }
}
# Docker Desktop на Windows иногда кеширует только локальную архитектуру multi-arch образа.
$arch = docker inspect --type image postgres:16-alpine --format '{{.Architecture}}'
Check 'image platform'
$archive = Join-Path ([IO.Path]::GetTempPath()) ("taskrunner-images-" + [guid]::NewGuid() + ".tar")
$remote = '/var/' + [IO.Path]::GetFileName($archive)
$copied = $false
try {
    docker image save --platform "linux/$arch" -o $archive coursework-taskrunner:local postgres:16-alpine
    Check 'save local platform'
    docker cp $archive "${node}:$remote"
    Check 'copy images to kind node'
    $copied = $true
    docker exec $node ctr -n k8s.io images import --platform "linux/$arch" $remote
    Check 'import local platform'
} finally {
    if (Test-Path -LiteralPath $archive) { Remove-Item -LiteralPath $archive }
    if ($copied) { docker exec $node rm -f $remote | Out-Null }
}
$nsYaml = kubectl --kubeconfig $Kubeconfig --context $ctx create namespace coursework --dry-run=client -o yaml
Check 'namespace manifest'
$nsYaml | kubectl --kubeconfig $Kubeconfig --context $ctx apply -f -
Check 'namespace'
$cmYaml = K create configmap queue-migrations "--from-file=$root/migrations" --dry-run=client -o yaml
$cmYaml | kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework apply -f -
Check 'migrations'
if ([string]::IsNullOrWhiteSpace($DbPassword)) {
    $DbPassword = [guid]::NewGuid().ToString('N')
}
$dbUrl = "postgres://runner:${DbPassword}@db:5432/tasks?sslmode=disable"
$secYaml = K create secret generic taskrunner-db-secret `
    "--from-literal=POSTGRES_USER=runner" `
    "--from-literal=POSTGRES_DB=tasks" `
    "--from-literal=POSTGRES_PASSWORD=$DbPassword" `
    "--from-literal=DATABASE_URL=$dbUrl" `
    --dry-run=client -o yaml
$secYaml | kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework apply -f -
Check 'db secret'
K apply -f "$PSScriptRoot/db.yaml"
K rollout status deploy/db --timeout=180s
# Скрипты из initdb.d запускаются только на пустом PVC, поэтому идемпотентные 004/005 докатываем явно.
foreach ($mig in '004_claim_fifo.sql', '005_indexes_and_checks.sql') {
    Get-Content -Raw "$root/migrations/$mig" | kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework exec -i deploy/db -- psql -X -v ON_ERROR_STOP=1 -U runner -d tasks -f -
    Check "migration $mig"
}
$revision = docker image inspect coursework-taskrunner:local --format '{{.Id}}'
Check 'worker image revision'
$appsYaml = (Get-Content -Raw "$PSScriptRoot/apps.yaml").Replace('value: "local"', ('value: "' + $revision.Trim() + '"'))
$appsYaml | kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework apply -f -
Check 'apply apps'
K rollout status deploy/api --timeout=120s
K rollout status deploy/worker --timeout=120s
K get pods -o wide
