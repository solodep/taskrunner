param(
    [Parameter(Mandatory)][string]$Kubeconfig,
    [string]$Kind = 'kind',
    [string]$DbPassword = $env:TASKRUNNER_DB_PASSWORD,
    [switch]$UseLocalImages
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path "$PSScriptRoot/../..").Path
$name = 'coursework-taskrunner'
$ctx = "kind-$name"
function Check([string]$step) { if ($LASTEXITCODE -ne 0) { throw "$step failed ($LASTEXITCODE)" } }
function K { & kubectl --kubeconfig $Kubeconfig --context $ctx -n coursework @args; Check 'kubectl' }

$clusters = & $Kind get clusters
Check 'kind get clusters'
if ($clusters -notcontains $name) {
    & $Kind create cluster --name $name --kubeconfig $Kubeconfig --wait 180s
    Check 'create cluster'
} else {
    & $Kind export kubeconfig --name $name --kubeconfig $Kubeconfig
    Check 'export kubeconfig'
}
if (!$UseLocalImages) {
    docker build -t coursework-taskrunner:local $root
    Check 'docker build'
    docker pull postgres:16-alpine
    Check 'postgres image'
}
& $Kind load docker-image coursework-taskrunner:local postgres:16-alpine --name $name
Check 'kind load docker-image'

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
K apply -f "$PSScriptRoot/apps.yaml"
K rollout status deploy/api --timeout=120s
K rollout status deploy/worker --timeout=120s
K get pods -o wide