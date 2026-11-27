# Обработчик фоновых задач

Курсовой проект на Go и PostgreSQL. Свободный воркер атомарно забирает задачу и получает ограниченное по времени право обработки. Если процесс остановится, следующий воркер сможет получить тот же UUID с новым номером попытки. При завершении база проверяет владельца, номер попытки и срок. Вычисление может повториться, а для одного UUID принимается не более одного результата.

## Первый запуск

Нужен Docker с Compose V2 в режиме Linux-контейнеров. Команды ниже выполняются в PowerShell из каталога с `compose.yaml`. Они запускают один API, PostgreSQL и три воркера. Для ранее созданного тома сначала проверьте версию схемы. [Обновление БД и параметры запуска](docs/operations.md)

```powershell
docker compose up -d --build --wait --scale worker=3
$base = 'http://127.0.0.1:18080'
Invoke-RestMethod "$base/readyz"
$id = [guid]::NewGuid().ToString()
$body = @{id=$id; dataset_id='orders-demo'; dataset_version='v1'} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$base/tasks" -ContentType 'application/json' -Body $body
Invoke-RestMethod -Uri "$base/tasks/$id"
```

Первый POST возвращает 201. Повтор с тем же телом возвращает 200 и состояние существующей задачи. Если GET застал `queued` или `running`, повторите последнюю команду. У завершенной задачи ожидаются `status=completed`, `result.count=3` и `result.total_kopecks=12500`. Команда `docker compose stop` останавливает стенд с сохранением данных.

