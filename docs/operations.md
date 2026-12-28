# Запуск и обслуживание

Для обычного стенда нужны Docker с Linux-контейнерами и Docker Compose V2. Go нужен для сборки из исходников и тестов. Kubernetes требует также kind и kubectl. Команды в этом руководстве рассчитаны на PowerShell.

| Параметр | Значение по умолчанию и назначение |
|---|---|
| `TASKRUNNER_API_PORT` / `TASKRUNNER_DB_PORT` | Порты Compose на 127.0.0.1, соответственно 18080 и 55432. Внутри сети контейнеров используются 8080 и 5432. |
| `DATABASE_URL` / `PGPASSWORD` | Строка подключения для API и воркера. В Compose в `DATABASE_URL` указан пользователь без пароля, а сам пароль передается отдельно через `PGPASSWORD` из `POSTGRES_PASSWORD`. Если `pool_max_conns` не указан, API открывает пул на 16 соединений, а воркер - на 4, чтобы масштабирование реплик не упиралось в дефолтный лимит PostgreSQL. |
| `api -addr` | При запуске из исходников API слушает `127.0.0.1:8080`, в контейнере - `:8080`. Лишние позиционные аргументы отклоняются. |
| `api -max-pending` / `TASKRUNNER_MAX_PENDING` | Лимит одновременно незавершенных задач (`queued` + `running`), по умолчанию 0 (без лимита). При достижении лимита новые задачи отклоняются с HTTP 429 и `Retry-After: 1`, повторная отправка существующего UUID продолжает работать. |
| `api -check-ready` | Проверяет HTTP-код `/readyz` по адресу `-addr` напрямую без системного прокси и выходит (код 0 означает HTTP 200). |
| `worker -once` | Опросить очередь один раз. Пустая очередь и успешная обработка дают код 0. Ошибка расчета и превышение `-task-timeout` дают код 1, даже если статус `failed` успешно записан в БД. При сбое записи или прерывании активной попытки сигналом код также ненулевой. Без `-once` после ошибки расчета или таймаута воркер переходит к следующей задаче. |
| `worker -lease` | Срок владения, по умолчанию 15 с. Технический минимум для процесса - 1 мс, практический минимум с учетом сетевой задержки БД - от 300 мс. Интервал продления равен трети срока. |
| `worker -poll-interval` | Пауза между опросами пустой очереди, по умолчанию 300 мс (должна быть положительной). |
| `worker -max-poll-interval` / `TASKRUNNER_MAX_POLL_INTERVAL` | Верхняя граница паузы опроса пустой очереди (0 - фиксированная пауза `-poll-interval`). При положительном значении пауза удваивается на пустых опросах до этого предела и сбрасывается после получения задачи. |
| `worker -task-timeout` | Максимальное время одного вычисления, по умолчанию 1 минута (должно быть положительным). |
| `worker -health-addr` | Адрес HTTP-проб воркера (`/healthz`, `/readyz`) в режиме демона; по умолчанию выключено, в Kubernetes задано `:8081`. |
| `worker -shutdown-grace` | Время на завершение активной задачи при получении `SIGINT`/`SIGTERM`. По умолчанию 0 (немедленная остановка, задача перевыдается после истечения срока); при положительном значении воркер дожидается завершения текущей попытки в пределах окна. |
| `worker -demo-delay` | Пауза перед расчетом. По умолчанию 0, в опыте kind 14 с. |
| `TASKRUNNER_POD_NAME` | В Kubernetes имя Pod добавляется к случайному идентификатору процесса в журнале. |

## Сервисы в Compose

API и воркеры используют один образ. Соберите его один раз, затем запустите PostgreSQL, API и три независимых воркера.

```powershell
docker compose build api
docker compose up -d --no-build --wait --scale worker=3
```

Compose ждет успешного ответа `/readyz` от API. Оба Go-сервиса перезапускаются при сбое (`restart: on-failure`). Состояние контейнеров показывает `docker compose ps`, журналы доступны через `docker compose logs --tail=100 api worker db`. Команда `docker compose stop` останавливает стенд с сохранением тома `taskdata`. При следующем запуске снова укажите `--scale worker=3`. [Постановка первой задачи](../README.md), [Конфигурация Compose](../compose.yaml).

При пустой очереди воркер ждет `-poll-interval` (по умолчанию 300 мс) и при заданном `-max-poll-interval` постепенно увеличивает паузу до этого предела. При временной ошибке БД непрерывный воркер делает паузу со случайным джиттером 0,5-1,5 с и снова опрашивает очередь. Это распространяется на потерю связи и на сообщения PostgreSQL о нехватке диска (`53100`) или памяти (`53200`). После восстановления ресурсов воркер продолжает обработку. При штатном завершении API дает начатым запросам до 20 с. В Compose у процесса API есть 25 с на остановку, у PostgreSQL - 60 с. Состояние процесса API проверяется через `/healthz`, доступность очереди для записи - через `/readyz`, наличие живых воркеров и состояние очереди - через `/workersz`. [Ответы HTTP](api.md)

## Обновление существующей базы

SQL-файлы применяются в порядке 001 -> 002 -> 003 -> 004 -> 005 -> 006. На новом томе PostgreSQL выполняет их автоматически при инициализации из `/docker-entrypoint-initdb.d/`. Если в локальном Compose остался старый том, проще всего пересоздать его через `docker compose down -v`, либо докатить недостающие миграции вручную после остановки сервисов:

```powershell
docker compose stop api worker
docker compose up -d --wait db
# при необходимости сохранить бэкап тома перед накаткой:
docker compose exec -T db pg_dump -U runner -d tasks -Fc -f /tmp/tasks.dump
docker compose cp db:/tmp/tasks.dump ./tasks.dump
docker compose exec -T db rm -f /tmp/tasks.dump
# накатить недостающий файл миграции (004, 005 и 006 идемпотентны):
docker compose exec -T db psql -v ON_ERROR_STOP=1 -U runner -d tasks -f /docker-entrypoint-initdb.d/004_claim_fifo.sql
docker compose exec -T db psql -v ON_ERROR_STOP=1 -U runner -d tasks -f /docker-entrypoint-initdb.d/005_indexes_and_checks.sql
docker compose exec -T db psql -v ON_ERROR_STOP=1 -U runner -d tasks -f /docker-entrypoint-initdb.d/006_worker_activity.sql
```

После обновления верните нужное число воркеров командой из раздела о Compose. [SQL-миграции](../migrations/)

## Запуск воркера из исходников в PowerShell

Понадобятся Go 1.26 или новее и запущенный Docker с Compose. Выполняйте команды из корня Go-модуля, где лежит `compose.yaml`.

```powershell
docker compose up -d --wait db
$env:DATABASE_URL = 'postgres://runner:local_demo@127.0.0.1:55432/tasks?sslmode=disable'
go build -o worker.exe ./cmd/worker
```

PostgreSQL доступна только на локальном интерфейсе. Compose создает том и применяет SQL-файлы из migrations по порядку при его первой инициализации. При изменении TASKRUNNER_DB_PORT поменяйте порт и в DATABASE_URL.

Для одного локального экземпляра API используйте `go run ./cmd/api` с тем же `DATABASE_URL`.

Для опыта с двумя локальными процессами оставьте очередь пустой, а из сервисов Compose оставьте в работе только `db`. Поставьте тестовую задачу прямой вставкой SQL. Каждый процесс с `-once` опросит очередь один раз. Событие `created` появляется при постановке через HTTP API. При прямой вставке журнал этого опыта начинается с `claimed`.

```powershell
docker compose exec -T db psql -U runner -d tasks -c "INSERT INTO tasks DEFAULT VALUES RETURNING id"
$a = Start-Process -FilePath .\worker.exe -ArgumentList '-once' -PassThru -WindowStyle Hidden
$b = Start-Process -FilePath .\worker.exe -ArgumentList '-once' -PassThru -WindowStyle Hidden
$a.WaitForExit()
$b.WaitForExit()
docker compose exec -T db psql -U runner -d tasks -c "SELECT t.id,t.status,r.accepted_attempt,r.order_count,r.total_kopecks FROM tasks t LEFT JOIN results r ON r.task_id=t.id ORDER BY t.created_at DESC"
docker compose exec -T db psql -U runner -d tasks -c "SELECT task_id,event_type,worker_id,attempt FROM task_events ORDER BY event_id"
```

Для нового ID ожидаются completed, попытка 1, количество 3 и сумма 12500. В журнале для этого ID будут claimed и completed с одним worker_id. Чтобы остановить БД с сохранением задач, выполните `docker compose stop db`.

## Локальный Kubernetes

В kind база использует свой PVC. Инструкция описывает установку, остановку занятого Pod, проверку перевыдачи и состояние тома после перезапуска PostgreSQL. [Инструкция Kubernetes](../deploy/k8s/README.md)
