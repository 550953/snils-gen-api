# SNILS Generator (test codes only)

Генерация **тестовых** СНИЛС без повторов.
Стек: **FastAPI · Postgres (Supabase free) · Render free (Docker)**.

> Юридически: СНИЛС — персональные данные. Используйте только на разрешённых тестовых контурах.

---

## Порядок деплоя

### 0. Lock-файл зависимостей (один раз и после каждого обновления пакетов)

В репозитории `requirements.txt` пока заглушка без хешей: Dockerfile на ней **не соберётся** (так задумано).
Нужен интернет. Лучший способ: в том же образе, что и Dockerfile, на любой ОС (на Windows и macOS lock, собранный локально, теряет Linux-зависимости вроде `uvloop` и `httptools`):

```bash
scripts/lock-docker.sh     # нужен Docker; внутри python:3.12.7-slim-bookworm запускает lock.sh
git add requirements.txt && git commit -m "lock dependencies"
```

Без Docker, только на Linux с Python 3.12: `scripts/lock.sh` (pip-compile --generate-hashes из requirements.in).
Если какой-то версии из `requirements.in` нет на PyPI, pip-compile скажет об этом: поправьте версию и повторите.

Версии в `requirements.in` закреплены через `==`. Образ ставит пакеты только с `--require-hashes`.

### 1. Supabase

1. Создайте проект (free). Для проверки SQL лучше второй, тестовый проект.
2. SQL Editor → выполните **по порядку**:
   - `sql/001_schema.sql`
   - `sql/002_functions.sql`
   - `sql/003_security.sql`
3. Задайте пароль роли (отдельной командой):
   ```sql
   alter role snils_app with password 'СГЕНЕРИРУЙТЕ_ДЛИННЫЙ_ПАРОЛЬ';
   ```
4. **Только на тестовом проекте:** выполните `sql/smoke_test.sql` (роль `postgres`). Тест идёт в одной транзакции и откатывается; результат — таблица OK / FAIL. На боевой БД его не запускают.
5. Connection string берите в панели: Project → **Connect** → **Session pooler** (порт **5432**; хост вида `aws-N-<регион>.pooler.supabase.com`, `N` и регион у каждого проекта свои, не выдумывайте их). Пользователь: `snils_app.<project-ref>` (не `postgres`), в конец добавьте `?sslmode=require`:
   ```
   postgresql://snils_app.<project-ref>:<ПАРОЛЬ>@<хост-пулера>:5432/postgres?sslmode=require
   ```
   Если в пароле есть спецсимволы (`@ : / ? # %`), их нужно закодировать: `python -c "import urllib.parse; print(urllib.parse.quote('ПАРОЛЬ', safe=''))"`. Проще сразу взять пароль из `secrets.token_urlsafe(32)`: в нём спецсимволов нет.
6. Регион проекта Supabase выберите рядом с регионом Render (в `render.yaml` это `frankfurt`, то есть EU Central): иначе каждый вызов БД получит лишние десятки миллисекунд.

### 2. Инициализация генератора (со смещением)

Локально, с тем же `SEED_SECRET`, что пойдёт в Render:

```bash
python -c "from app.permutation import compute_seed_fp; print(compute_seed_fp('ВАШ_SEED_SECRET'))"
```

В SQL Editor боевой БД:

```sql
select * from snils.init_state(
  998998001::bigint,          -- domain_size
  1001999::bigint,            -- domain_offset (заморожен после init_state)
  'вставьте_seed_fp_сюда',    -- из команды выше
  8::smallint                 -- feistel_rounds
);

select snils.audit();         -- ожидайте "ok": true
```

Смещение 1 001 999 и размер 998 998 001 в сумме дают ровно 10^9: все коды лежат в диапазоне 001-001-999 … 999-999-999 (номера до 001-001-998 генератор не выдаёт).
`SEED_SECRET`, `DOMAIN_SIZE`, `DOMAIN_OFFSET`, `FEISTEL_ROUNDS` после `init_state` **никогда не меняйте**: при расхождении сервис не выдаст ни одного кода (проверка при старте).

### 3. GitHub → Render

1. Залейте в **private** (или public) GitHub-репозиторий **содержимое папки `snils-gen`**: `render.yaml` и `Dockerfile` должны лежать в корне репозитория, иначе Render их не найдёт. Папки `plan/` и файлы ТЗ из архива рядом с ней в репозиторий не нужны. Секретов в коде нет; `.env` и `*.db` в `.gitignore`.
2. [Render](https://render.com) → New → Blueprint → репо (подхватит `render.yaml`).
3. В Environment задайте **только** (значения свои):
   - `API_KEY_CLIENT`
   - `API_KEY_ADMIN`
   - `DATABASE_URL`
   - `SEED_SECRET`

   Ключи и `SEED_SECRET` — не короче 32 символов (`python -c "import secrets; print(secrets.token_urlsafe(32))"`), ключи client и admin должны различаться, иначе сервис не стартует.
4. Deploy. Health check: `GET /healthz` → `{"ok":true}`.
5. Проверьте `GET /v1/status`: `db_state: online`, `verified: true`, заполнены `last_flush` и `next_index`.

### 4. Keep-alive (обязательно на free)

Render free засыпает через ~15 мин без трафика.
Поставьте внешний ping на `https://<your-service>.onrender.com/healthz` каждые 5–10 минут
(UptimeRobot, cron-job.org и т.п.).

---

## Переменные окружения

Полный список с значениями по умолчанию — в `.env.example`. Главное:

| Переменная | По умолчанию | Смысл |
|---|---|---|
| `API_KEY_CLIENT`, `API_KEY_ADMIN`, `DATABASE_URL`, `SEED_SECRET` | — (обязательны) | секреты; ключи и seed ≥ 32 символов, client ≠ admin (включая `_PREV`) |
| `API_KEY_*_PREV` | пусто | прежние ключи на время ротации |
| `MAX_RUN_SEC` | 900 | максимум `duration_sec` для задачи `run` |
| `MAX_CONCURRENT_JOBS` / `MAX_QUEUED_JOBS` | 2 / 20 | параллельные и ожидающие задачи; очередь полна → 429 `queue_full` |
| `REQUEST_BODY_MAX_BYTES` | 262144 | больше → 413 (по `Content-Length` и по фактическим байтам, в том числе chunked) |
| `PRE_AUTH_RPS` | 20 | лимит запросов в секунду с одного IP **до** проверки ключа (burst = 2×) |
| `RATE_LIMIT_PER_MINUTE` | 120 | лимит на ключ |
| `FORWARDED_ALLOW_IPS` | `127.0.0.1` (Dockerfile) | чьим `X-Forwarded-For` верить; читает uvicorn |
| `CLIENT_IP_FROM_RIGHT` | 0 | какой элемент `X-Forwarded-For` считать клиентом, считая справа (0 = выбор uvicorn, подделываемый); см. ниже |
| `DB_CONNECT_TIMEOUT` / `DB_POOL_MAX` | 5 / 2 | таймаут подключения, размер пула (лимит роли 5) |
| `RAM_CEILING_MB`, `RAM_FLUSH_PCT/PAUSE_PCT/STOP_PCT` | 512, 50/75/85 | пороги governor |
| `STORE_CODES` | `off` | реализован только `off`; `audit`/`strict` отвергаются при старте (в SQL есть `claim_codes`, но приложение его пока не вызывает) |
| `FLUSH_INTERVAL_SEC` | 300 | период сброса прогресса и outbox |

### Прокси и IP-лимиты (важно)

Блокировка после 5 неверных ключей за 10 минут и `PRE_AUTH_RPS` считаются **по IP**.
Если оставить `FORWARDED_ALLOW_IPS=127.0.0.1`, а перед сервисом стоит чужой прокси, все клиенты получат один IP.
Поэтому в `render.yaml` задано `"*"`: это допустимо только потому, что контейнер доступен лишь через прокси Render.
Побочный эффект: клиент может подставить свой `X-Forwarded-For` и обойти лимиты по IP. Лимит по ключу и сам ключ (длинный случайный) от этого не зависят.
Render не очищает пришедший от клиента `X-Forwarded-For`, а только дописывает справа, поэтому левый элемент подделывается.
`CLIENT_IP_FROM_RIGHT=n` берёт n-й элемент справа: его пишут только прокси. Значение по умолчанию 0, потому что цепочку прокси Render документация не фиксирует, а неверное n опасно: если выбрать адрес прокси, все клиенты получат один IP и блокировка после неверных ключей заденет всех.
Как подобрать n на живом сервисе:
1. `curl -H "X-API-Key: $CLIENT" https://<сервис>/v1/status`: смотрите поле `client_ip`.
2. Повторите с `-H "X-Forwarded-For: 1.2.3.4"`.
3. Нужное n: при котором `client_ip` равен вашему реальному адресу (узнать: `curl https://api.ipify.org`) **и не меняется** от поддельного заголовка. Задайте `CLIENT_IP_FROM_RIGHT=n` в Render и повторите проверку.
Блокировка по IP действует и на верный ключ с заблокированного IP (иначе перебор ничем не ограничивался бы).

---

## Примеры curl

```bash
export BASE=https://<your-service>.onrender.com
export KEY=ваш_API_KEY_CLIENT

curl -s "$BASE/healthz"

# batch-задача (Idempotency-Key: 1..128 символов [A-Za-z0-9_.:-], иначе 422 bad_idempotency_key)
curl -s -X POST "$BASE/v1/jobs" \
  -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"kind":"batch","count":100}'

# timed-задача: 30 с, один код в секунду (rate: число | "max" | "every_N")
curl -s -X POST "$BASE/v1/jobs" -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"kind":"run","duration_sec":30,"rate":1}'

# статус задачи (поллинг заодно держит инстанс живым); коды — страницами
curl -s "$BASE/v1/jobs/<job_id>?offset=0&limit=100" -H "X-API-Key: $KEY"

# остановить задачу
curl -s -X POST "$BASE/v1/jobs/<job_id>/stop" -H "X-API-Key: $KEY"

# состояние сервиса (в БД не ходит)
curl -s "$BASE/v1/status" -H "X-API-Key: $KEY"

# проверить код
curl -s -X POST "$BASE/v1/check" -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"code":"112-233-445 95"}'

# поставить метку / пакет меток
curl -s -X POST "$BASE/v1/marks" -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"code":"112-233-445 95","status":"accepted","note":"прошёл проверку"}'
curl -s -X POST "$BASE/v1/marks/batch" -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"items":[{"code":"112-233-445 95","status":"accepted"}]}'

# история меток кода и список текущих меток (since — ISO 8601, status — ^[a-z][a-z0-9_]{1,31}$)
curl -s -X POST "$BASE/v1/marks/lookup" -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"code":"112-233-445 95"}'
curl -s "$BASE/v1/marks?status=accepted&since=2026-01-01T00:00:00Z&limit=50" -H "X-API-Key: $KEY"
```

Admin-эндпоинты — с `API_KEY_ADMIN`:

```bash
curl -s -X POST "$BASE/v1/admin/flush" -H "X-API-Key: $API_KEY_ADMIN"
curl -s -X POST "$BASE/v1/admin/statuses" -H "X-API-Key: $API_KEY_ADMIN" -H "Content-Type: application/json" \
  -d '{"status":"blocked","description":"заблокирован","excludes_generation":true}'
```

### Что возвращают новые поля

- `GET /v1/status`: `db_state`, `verified`, `last_flush {at, ok, error}`, `next_index` и `next_index_at` (значение `generator_state.next_index` на последнем успешном flush; при сбое остаётся последнее известное), `outbox {count, dead_total}`, `allocator`, `governor`, `store`, `active_jobs`, `last_audit`.
- `POST /v1/check` и `/v1/marks/lookup`: `checksum` (`"valid"` — контрольное число было и верно, `"absent"` — передано только тело) и `issued_state`:
  `issued` (выдан), `leased` (в арендованном блоке: **мог** быть выдан, а мог и нет — `issued` ставится по прогрессу, который уходит в БД раз в `FLUSH_INTERVAL_SEC` (300 с), поэтому только что выданный код ещё минуты показывается как `leased`; код из брошенной аренды остаётся `leased` навсегда), `never`, `outside_domain` (вне диапазона генератора), `null` — БД недоступна.
  `/v1/check` при недоступной БД отвечает 200 с `issued_state:null`, `db_available:false`; `/v1/marks/lookup` в этом случае отвечает 503 `db_unavailable` (историю меток без БД показать нечем).
- `GET /v1/jobs/{id}`: `started_at` (когда воркер взял задачу), `elapsed_sec`, `speed_per_sec` (`generated / elapsed`; у ещё не стартовавшей задачи и у ответа из Postgres — `null`).
  **Постраничность:** `codes` — это кольцо из **500 последних** кодов задачи, а не все выданные. Листается `offset` (≥0) и `limit` (1..500); в ответе `codes_offset` и `codes_count`. Если нужны все коды большой задачи, забирайте их небольшими пачками, пока задача идёт.
  Результат живёт 10 минут после завершения, затем статус `expired`.
- Метки при недоступной БД: ответ `{"result":"queued", ...}` значит «принято в локальный outbox (до 10 000)», а **не** «сохранено в БД». Outbox лежит в SQLite (`SQLITE_PATH`, по умолчанию `/tmp`), а диск на free-тарифе Render эфемерный: если инстанс перезапустится или уснёт до возвращения БД, эти метки пропадут. Клиенту, для которого метка важна, нужно после ответа `queued` перепроверить её через `/v1/marks/lookup`. Когда БД вернётся, метки отправляются в порядке поступления. Отвергнутые Postgres метки переносятся в `outbox_dead` (до 1000), счётчик — `outbox.dead_total`.

### Ошибки

Тело всегда `{"error": "<код>", "request_id": "...", ...}`; текст исключений, DSN, ключи и коды в ответы и логи не попадают.

| HTTP | `error` | Когда |
|---|---|---|
| 400 | `invalid_format` | код не разобран |
| 422 | `bad_checksum` (+`expected`) | контрольное число неверно |
| 422 | `bad_idempotency_key`, `bad_since`, `bad_status`, `note_required`, `status_or_note_required`, `no_valid_items` (+`rejected`) | неверные входные данные |
| 400 / 409 | `invalid_count`, `invalid_duration`, `invalid_rate` / `idempotency_conflict` | параметры задачи; тот же ключ с другим телом |
| 401 | `unauthorized` | нет ключа или ключ неверный |
| 413 | `payload_too_large` | тело больше `REQUEST_BODY_MAX_BYTES` |
| 429 | `queue_full`, `too_many_auth_failures`, `rate_limited` (+`Retry-After`) | очередь, блокировка по IP, лимиты |
| 503 | `db_unavailable`, `shutting_down`, `outbox_full` | БД недоступна, остановка сервиса, очередь меток полна |
| 500 | `internal` | прочие ошибки БД и сервера |

---

## Локальный запуск и тесты

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt        # runtime-пакеты из requirements.in + pytest
cp .env.example .env                       # заполнить реальными значениями

uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload

pytest -q                                  # основной прогон
```

В песочнице без pytest/pydantic/psycopg/fastapi: `python tools/run_tests.py` (мини-раннер и заглушки).
Тесты, которым нужен настоящий FastAPI (`TestClient`), в таком режиме пропускаются.
Если pytest установлен, `tools/run_tests.py` не используйте: на фикстурах он падает; запускайте `pytest -q`.

---

## Структура

```
app/           # код сервиса (api, auth/security, jobs, allocator, syncer, governor, db, store, statuses, ...)
sql/           # 001 → 002 → 003 (Postgres), smoke_test.sql, local_schema.sql (SQLite-буфер)
scripts/       # seed_fp.py, lock.sh / lock-docker.sh (сборка requirements.txt с хешами)
tests/         # unit- и интеграционные тесты
tools/         # run_tests.py (раннер без pytest)
Dockerfile, render.yaml, requirements.in, requirements.txt, .env.example
```

## Отличия от исходного плана

- Смещение домена: коды начинаются с 001-001-999 (`DOMAIN_OFFSET=1001999`), размер 998 998 001; сумма ровно 10^9.
- Чтение и запись БД идут через методы `Database` (в `api.py` нет прямых SQL-запросов); вызовы из запросов API делают одну попытку с таймаутом, лесенка повторов работает только в потоке syncer.
- У БД три состояния: `online` → `degraded` (одна попытка в запросе, без ожидания) → `offline` (одна проба в минуту). Пока БД не `online`, выдача идёт из заранее взятого резерва; закончился — задача завершается `failed` («no codes available»).
- Метки: нормализация статусов (`other` + заметка `status=<текст>`) одинаково в Python и SQL; при недоступной БД — очередь outbox с порядком по id и `outbox_dead`.
- Безопасность: нет `time.sleep` при неверном ключе (сразу 429 + `Retry-After`); лимит по IP до проверки ключа; лимит тела 413 в middleware; фиксированный формат ошибок без текстов исключений; в логах только имя класса и место ошибки.
- Зависимости закреплены `==` и ставятся с проверкой хешей; lock собирает владелец (`scripts/lock-docker.sh` или `scripts/lock.sh`).
- `GET /v1/jobs/{id}`: `codes` — кольцо из 500 последних кодов; результат живёт 10 минут.

## Безопасность аккаунтов и Supabase

Делается руками один раз, до публичного запуска:

- **Supabase.** Отключите Data API (PostgREST) в настройках проекта: схема `snils` не должна быть доступна снаружи. Откройте Security Advisor и убедитесь, что по схеме `snils` нет замечаний (RLS включён, права anon/authenticated отозваны в `003_security.sql`).
- **Роли.** В Render кладите только строку роли `snils_app`. Ключ `service_role` и строка роли `postgres` в Render не нужны; строка владельца нужна лишь локально для `pg_dump`.
- **2FA** включите на GitHub, Render и Supabase.
- **GitHub.** Репозиторий лучше private. Включите secret scanning и push protection, а также Dependabot alerts. Проверка зависимостей локально: `pip install pip-audit && pip-audit -r requirements.txt`.
- **Секреты.** `API_KEY_*`, `SEED_SECRET` и пароль `snils_app` генерируйте через `secrets.token_urlsafe(32)`; `SEED_SECRET` держите ещё и в менеджере паролей.

## Сопровождение

- **Бэкап:** `pg_dump` раз в неделю (на бэкапы free-тарифа Supabase не рассчитывайте):
  ```bash
  pg_dump "$DATABASE_URL_ADMIN" --schema=snils --format=custom --file=snils-$(date +%F).dump
  ```
  Нужна строка подключения владельца (роль `postgres`): `pg_dump` должен читать все таблицы схемы `snils`. Храните дамп вместе с `SEED_SECRET` в менеджере паролей: без seed коды не воспроизвести.
- **Аудит:** `select snils.audit();` раз в неделю, ожидается `"ok": true`; тот же результат видно в `/v1/status → last_audit`.
- **Supabase pause:** проект free ставится на паузу после недели без активности. Пока инстанс Render бодрствует, syncer сам обращается к БД (janitor/audit раз в 10 минут), так что ping `/healthz` обычно достаточен; если сервис долго простаивал, проверьте проект в панели Supabase.
- **Ротация ключей:** положить новый ключ в `API_KEY_*`, старый в `API_KEY_*_PREV`, после перехода клиентов убрать `_PREV`.
- **Обновление зависимостей:** поменять версию в `requirements.in` → `scripts/lock-docker.sh` → прогнать тесты → закоммитить оба файла.

## Важные решения

- Уникальность по построению: `code = offset + permute(index)` (Feistel + cycle-walking).
- Аренда блоков индексов в Postgres (exclusion constraint, без пересечений между инстансами).
- `STORE_CODES=off` по умолчанию (на free лимит 500 МБ).
- Коды, ключи, `DATABASE_URL` не логируются.

## Ограничения free-тарифов

| Что | Эффект |
|-----|--------|
| Render sleep ~15 мин | Нужен external ping; длинные `run` без поллинга оборвутся |
| 512 МБ RAM | Governor режет на 50/75/85% |
| Эфемерный диск | SQLite в `/tmp` — только буфер, не источник правды |
| Supabase pause | Нужна периодическая активность (пока инстанс жив, её даёт syncer) |

Для продакшен-SLA нужен платный план. Для тестовой генерации по запросу free достаточно.
