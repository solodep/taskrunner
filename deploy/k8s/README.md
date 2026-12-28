# Демонстрация восстановления в Kubernetes

Один узел `kind` на локальной машине, отдельный namespace `coursework`, один API, три воркера и PostgreSQL с `PersistentVolumeClaim`. В Compose и Kubernetes используется один `Dockerfile`.

## Запуск из PowerShell

Включите Docker Desktop в режиме Linux-контейнеров. Нужны `kubectl` и `kind` в `PATH` (при необходимости путь к `kind.exe` можно передать флагом `-Kind`). Команды выполняются из корня репозитория:

```powershell
$cfg = Join-Path ([IO.Path]::GetTempPath()) 'taskrunner-demo.kubeconfig'
.\deploy\k8s\install.ps1 -Kubeconfig $cfg
$runs = New-Item -ItemType Directory -Force -Path reports/runs
$trace = Join-Path $runs.FullName ("k8s-demo-" + (Get-Date -Format 'yyyyMMdd-HHmmssfff') + '.jsonl')
.\deploy\k8s\demo.ps1 -Kubeconfig $cfg -Trace $trace
```

При уже собранном образе `coursework-taskrunner:local` и локальном `postgres:16-alpine` можно добавить `-UseLocalImages`.

`install.ps1` загружает образы в узел `kind`, настраивает подключение к PostgreSQL, применяет миграции (`004`-`006` докатываются явно на уже существующем PVC) и разворачивает API с тремя воркерами. Каждый Pod воркера открывает HTTP-пробы `/healthz` и `/readyz` на порту `8081` (`-health-addr :8081`).

При первой установке на пустой стенд скрипт создает Secret `taskrunner-db-secret`. Пароль можно задать через `-DbPassword` или `TASKRUNNER_DB_PASSWORD`. По умолчанию скрипт генерирует случайный пароль.

При повторной установке скрипт использует существующий Secret. Передача другого пароля останавливает установку, поскольку смена Secret не меняет пароль в самой базе. Если Secret утрачен, а том `task-data` сохранился, укажите исходный пароль. Удалять том для повторной установки не требуется.

## Что показывает сценарий `demo.ps1`

1. Проверяет готовность трех Pod воркеров, открывает `port-forward` на `127.0.0.1:18089` и ждет `200` от `/readyz`.
2. Создает задачу через `POST /tasks` и считывает из PostgreSQL имя Pod-владельца первой попытки.
3. Удаляет занятый Pod во время вычисления (`-demo-delay 14s`, `-lease 9s`).
4. После истечения срока владения другой Pod воркера забирает задачу со второй попыткой, завершает ее и сохраняет единственный результат.
5. Сверяет через API и напрямую в PostgreSQL исходный UUID, `count=3`, `total_kopecks=12500`, журнал событий и восстановление трех реплик `worker`.

## Хранилище и очистка

Проверка сохранности данных на PVC при замене Pod PostgreSQL:

```powershell
kubectl --kubeconfig $cfg --context kind-coursework-taskrunner -n coursework rollout restart deployment/db
kubectl --kubeconfig $cfg --context kind-coursework-taskrunner -n coursework rollout status deployment/db
```

Полное удаление демонстрационного кластера:

```powershell
kind delete cluster --name coursework-taskrunner --kubeconfig $cfg
```
