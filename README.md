# calcengine

Движок резюмируемого расчёта агрегированных данных с дебаунсингом триггеров.

---

## Задание

### Контекст

Есть два вида данных:

- **data\_input** — сырые данные, которые постоянно обновляются через внешний пайплайн. В данном примере это события игровых сессий игроков: режим игры (`game_mode`), заработанные очки (`session_points`), время сессии (`played_at`).
- **data\_output** — агрегированные данные, рассчитанные на основе `data_input`: суммарные и средние очки, количество сессий — по каждому режиму игры за каждый месяц.

### Проблема

Раньше расчёт `data_output` запускался при каждом обновлении `data_input`. Это стало невозможным: данные обновляются слишком часто, а сам расчёт — тяжёлая ClickHouse-агрегация, которая выполняется долго.

### Требования

1. **Дебаунсинг**: не запускать расчёт на каждое обновление — ждать «тихого периода» после последнего изменения данных.
2. **Checkpoint / Resume**: расчёт разбит на шаги (партиции по месяцам). После рестарта сервиса — продолжить с первой незавершённой партиции, не пересчитывать уже готовые.
3. **needs\_recalculation**: если во время расчёта пришли новые данные — дождаться завершения текущего расчёта, после чего автоматически запустить новый.
4. **Ручной триггер**: программист может обновить `data_input` вне пайплайна и запустить расчёт через HTTP API.
5. **Прогресс**: во время выполнения каждой партиции сохранять прогресс (количество обработанных строк) для мониторинга.

---

## Архитектура

### Почему ClickHouse не умеет resume нативно

ClickHouse **не поддерживает** возобновление прерванного `SELECT`-запроса. `INSERT INTO ... SELECT` атомарен на уровне партиции: либо всё записано, либо ничего. Нативный resume есть только у мутаций (`ALTER TABLE ... UPDATE/DELETE`), но не у аналитических запросов.

### Решение: партиционированное выполнение

Один логический расчёт разбивается на N физических ClickHouse-запросов — по одному на каждый `toYYYYMM(played_at)` (месячную партицию в данных):

```sql
-- один запрос на одну партицию
INSERT INTO data_output (game_mode, total_points, avg_points, session_count, range_key, calculated_at)
SELECT
    game_mode,
    sum(session_points) AS total_points,
    avg(session_points) AS avg_points,
    count()             AS session_count,
    toUInt32(202401)    AS range_key,
    now()               AS calculated_at
FROM data_input FINAL
WHERE toString(toYYYYMM(played_at)) = '202401'
GROUP BY game_mode
```

MySQL хранит статус каждой партиции. При рестарте — партиции со статусом `completed` пропускаются, обработка продолжается со следующей.

### Progress tracking

Go-клиент ClickHouse поддерживает `clickhouse.WithProgress(fn)` — callback, который вызывается сервером во время выполнения запроса с текущим прогрессом (`Rows`, `Bytes`, `TotalRows`). Движок сохраняет `rows_processed` в MySQL при каждом вызове callback.

> ⚠️ `rows_processed` используется **только для мониторинга** — не для resume. Resume основан исключительно на статусе (`completed` / не `completed`). Sub-row resume внутри одной партиции невозможен из-за атомарности ClickHouse INSERT.

---

## Структура проекта

```
calcengine/
├── cmd/
│   └── main.go                    # точка входа: wire всех компонентов, HTTP-сервер
├── internal/
│   ├── model/
│   │   └── types.go               # доменные типы: Job, Checkpoint, статусы
│   ├── store/
│   │   ├── mysql.go               # CRUD для calc_jobs и calc_checkpoints
│   │   └── clickhouse.go          # InsertDataInput, GetDistinctPartitions, CalculatePartition
│   ├── calculator/
│   │   └── engine.go              # оркестратор: resume-логика, прогресс, вызов ClickHouse
│   ├── scheduler/
│   │   └── scheduler.go           # debounce-таймер + needs_recalculation
│   ├── pipeline/
│   │   └── ingester.go            # симулятор потока игровых сессий
│   └── api/
│       └── handler.go             # HTTP: POST /api/trigger, GET /api/jobs, GET /api/jobs/:id
├── migrations/
│   ├── mysql.sql                  # DDL для calc_jobs и calc_checkpoints
│   └── clickhouse.sql             # DDL для data_input и data_output
├── tests/
│   └── integration_test.go        # один end-to-end тест, демонстрирующий всё
├── docker-compose.yml
└── go.mod
```

---

## Схемы баз данных

### MySQL — состояние расчётов

```sql
-- Один джоб = один запуск полного расчёта data_output
CREATE TABLE calc_jobs (
    id                  VARCHAR(36) PRIMARY KEY,
    status              ENUM('pending','running','completed','failed') NOT NULL DEFAULT 'pending',
    triggered_by        ENUM('pipeline','manual') NOT NULL,
    needs_recalculation TINYINT(1) NOT NULL DEFAULT 0,  -- флаг: нужен повторный расчёт
    created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at          DATETIME NULL,
    completed_at        DATETIME NULL,
    error_message       TEXT NULL
);

-- Один чекпоинт = одна месячная партиция внутри джоба
CREATE TABLE calc_checkpoints (
    job_id         VARCHAR(36) NOT NULL,
    range_key      VARCHAR(20) NOT NULL,   -- '202401', '202402', ...
    status         ENUM('pending','running','completed','failed') NOT NULL DEFAULT 'pending',
    started_at     DATETIME NULL,
    completed_at   DATETIME NULL,
    rows_processed BIGINT NOT NULL DEFAULT 0,  -- для мониторинга прогресса
    PRIMARY KEY (job_id, range_key)
);
```

### ClickHouse — данные

```sql
-- Входные данные: игровые сессии игроков
CREATE TABLE data_input (
    player_id      UInt64,
    game_mode      LowCardinality(String),   -- battle_royale, ranked, co_op, story_mode, pvp
    session_points Float64,                   -- очки за сессию (100–5000)
    played_at      DateTime
) ENGINE = ReplacingMergeTree(played_at)
PARTITION BY toYYYYMM(played_at)             -- партиция = месяц, совпадает с checkpoint.range_key
ORDER BY player_id;

-- Выходные данные: агрегация по режиму игры за месяц
CREATE TABLE data_output (
    game_mode      LowCardinality(String),
    total_points   Float64,
    avg_points     Float64,
    session_count  UInt64,
    range_key      UInt32,                   -- 202401, 202402, ...
    calculated_at  DateTime
) ENGINE = ReplacingMergeTree(calculated_at)
ORDER BY (range_key, game_mode);
```

---

## Как это работает

### 1. Дебаунсинг

```
data_input обновился → Signal()
  │
  ├─ если джоб уже запущен → needs_recalculation = true
  │
  └─ иначе → reset debounce timer (N секунд)
               │
               └─ тишина N секунд → CreateJob + Engine.Run()
```

10 быстрых обновлений с интервалом 20мс при дебаунсе 300мс создадут ровно **1 джоб**.

### 2. Checkpoint Resume

```
Engine.Run(job):
  1. GetDistinctPartitions()  →  ['202401', '202402', '202403']
  2. EnsureCheckpoints()      →  создать записи в MySQL (INSERT IGNORE)
  3. GetPendingCheckpoints()  →  только status IN ('pending','running','failed')
  4. для каждой партиции:
       MarkRunning → CalculatePartition → MarkCompleted
```

При рестарте шаг 3 вернёт только незавершённые партиции — уже `completed` не тронет.

### 3. needs\_recalculation

```
Signal() во время работы джоба
  → SetNeedsRecalculation(runningJobID, true)

Engine.Run() завершился
  → onCompleted() читает job.NeedsRecalculation
  → если true: сбросить флаг, создать новый джоб, запустить Engine.Run()
```

### 4. Ручной триггер

```
POST /api/trigger
  → CreateJob(triggered_by='manual')
  → Engine.Run() в горутине
  → 202 Accepted + {"job_id": "...", "status": "pending"}
```

---

## HTTP API

| Метод | Путь | Описание |
|-------|------|----------|
| `POST` | `/api/trigger` | Запустить расчёт вручную |
| `GET` | `/api/jobs` | Последние 20 джобов |
| `GET` | `/api/jobs/:id` | Статус джоба + чекпоинты по партициям |

### Пример ответа GET /api/jobs/:id

```json
{
  "job": {
    "ID": "3543d7cd-...",
    "Status": "completed",
    "TriggeredBy": "pipeline",
    "NeedsRecalculation": false,
    "CreatedAt": "2024-01-15T10:00:00Z",
    "StartedAt": "2024-01-15T10:00:05Z",
    "CompletedAt": "2024-01-15T10:00:08Z"
  },
  "checkpoints": [
    {"JobID": "3543d7cd-...", "RangeKey": "202401", "Status": "completed", "RowsProcessed": 5},
    {"JobID": "3543d7cd-...", "RangeKey": "202402", "Status": "completed", "RowsProcessed": 5},
    {"JobID": "3543d7cd-...", "RangeKey": "202403", "Status": "completed", "RowsProcessed": 5}
  ]
}
```

---

## Зависимости

| Пакет | Назначение |
|-------|-----------|
| `github.com/ClickHouse/clickhouse-go/v2` | ClickHouse driver с поддержкой `WithProgress` |
| `github.com/go-sql-driver/mysql` | MySQL driver |
| `github.com/google/uuid` | Генерация UUID для job ID |
| `github.com/stretchr/testify` | Assert в тестах |
| `github.com/testcontainers/testcontainers-go` | Запуск реальных ClickHouse + MySQL в тестах |

---

## Запуск

### Тесты (рекомендуется, требуется Docker)

```bash
go test ./tests/... -v -timeout 300s
```

Testcontainers автоматически поднимает ClickHouse и MySQL, прогоняет все сценарии и останавливает контейнеры.

Тест `TestCalcEngine` последовательно демонстрирует:
1. **Debounce** — 10 сигналов → 1 джоб
2. **Checkpoint resume** — симуляция краша, перезапуск с чекпоинта
3. **Manual trigger** — `POST /api/trigger` → завершённый джоб
4. **needs_recalculation** — сигнал во время работы → автозапуск второго джоба
5. **Progress tracking** — `rows_processed` в чекпоинтах
6. **Проверка data_output** — корректные агрегаты по game_mode/месяцу

### Локальный запуск (одна команда)

```bash
./run.sh
```

Скрипт:
1. Поднимает ClickHouse и MySQL через `docker compose up -d`
2. Ждёт готовности каждого сервиса (healthcheck в цикле)
3. Запускает `go run ./cmd/main.go`

Сервис симулирует поток игровых сессий через дебаунсер. API доступен на `http://localhost:8080`.

Переменные окружения (все необязательны, есть дефолты):

| Переменная | По умолчанию | Описание |
|-----------|-------------|---------|
| `MYSQL_DSN` | `root:root@tcp(localhost:3306)/calcengine?parseTime=true` | MySQL DSN |
| `CLICKHOUSE_DSN` | `clickhouse://default:clickhouse@localhost:9000/default` | ClickHouse DSN |
| `DEBOUNCE_DELAY` | `5s` | Тихий период перед запуском расчёта |
| `HTTP_PORT` | `8080` | Порт HTTP сервера |

```bash
# Кастомный дебаунс и порт
DEBOUNCE_DELAY=10s HTTP_PORT=9090 ./run.sh
```

> **Важно:** ClickHouse в docker-compose запускается с паролем `clickhouse` для пользователя `default`. DSN должен его включать: `clickhouse://default:clickhouse@localhost:9000/default`.

---

## Пример вывода тестов

```
==> Step 1: Debounce — sending 10 rapid signals, expecting 1 job
[scheduler] debounce started (300ms)
[scheduler] debounce reset       ← 9 раз сбросили таймер
[scheduler] starting pipeline job 3543d7cd-...
[job 3543d7cd-...] processing 3/3 partitions
[job 3543d7cd-...] partition 202401: progress rows=30 total=30
[job 3543d7cd-...] partition 202401: completed, rows=5
...
job 3543d7cd-...: status=completed triggered_by=pipeline  ✓

==> Step 2: Checkpoint resume — simulating crash after 1st partition
crashed job 781fbd39-...: partition[0]=202401 marked completed with rows=7
[job 781fbd39-...] processing 2/3 partitions   ← partition 202401 пропущена
[job 781fbd39-...] partition 202402: completed, rows=10
resume verified: partition[0] rows_processed=7 (unchanged)  ✓

==> Step 4: needs_recalculation
[scheduler] job running, setting needs_recalculation
[job a0db82a1-...] completed
[scheduler] needs_recalculation=true, starting new job  ← автозапуск
[job f8aeb9b3-...] completed  ✓

==> Step 6: Verify data_output contents
game_mode=battle_royale  range_key=202401  sessions=6  total_pts=17522  avg_pts=2920
game_mode=co_op          range_key=202401  sessions=6  total_pts=16139  avg_pts=2690
game_mode=pvp            range_key=202401  sessions=6  total_pts=11316  avg_pts=1886
game_mode=ranked         range_key=202401  sessions=6  total_pts=17448  avg_pts=2908
game_mode=story_mode     range_key=202401  sessions=6  total_pts=17402  avg_pts=2900
...
```
