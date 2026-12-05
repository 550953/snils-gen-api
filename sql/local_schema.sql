-- local_schema.sql — SQLite 3.35+. ТОЛЬКО буфер и тесты, НЕ источник правды.
-- Источник правды по уникальности — Postgres (leases + next_index).
-- На free Render диск стирается при рестарте/деплое/засыпании: файл держать в /tmp, права 0600.
-- Здесь нет: справочника статусов, генератора состояния, аренды блоков, audit —
-- всё это в Postgres. SQLite хранит только то, что ждёт отправки туда.

pragma journal_mode = wal;
pragma foreign_keys = on;
pragma busy_timeout = 5000;

create table if not exists meta (          -- schema_version, seed_fp, instance_id, last_sync_ok
  k text primary key,
  v text not null
);
insert or ignore into meta (k, v) values ('schema_version', '1');

-- Метки, ждущие отправки в Postgres (БД недоступна). Лимит очереди держит приложение (10 000).
create table if not exists outbox_marks (
  id         integer primary key autoincrement,
  snils_body integer not null check (snils_body between 0 and 999999999),
  status     text    not null check (length(status) <= 64),
  note       text    check (length(note) <= 500),
  source     text    check (length(source) <= 64),
  attempts   integer not null default 0 check (attempts >= 0),
  next_try   text,                                   -- UTC 'YYYY-MM-DD HH:MM:SS'
  created_at text    not null default (datetime('now'))
);
create index if not exists outbox_next_idx on outbox_marks (next_try, id);

-- Метки, которые Postgres отверг окончательно (не временная ошибка). Не более 1000 строк.
create table if not exists outbox_dead (
  id         integer primary key autoincrement,
  snils_body integer not null check (snils_body between 0 and 999999999),
  status     text    not null check (length(status) <= 64),
  reason     text    not null check (length(reason) <= 200),
  created_at text    not null default (datetime('now'))
);

-- Блоки, арендованные у Postgres ЗАРАНЕЕ (work + reserve), и их прогресс.
-- Нужны, чтобы при живом процессе слать прогресс пакетом. Аренду здесь не создаём:
-- блок появляется только после успешного snils.lease_block() в Postgres.
create table if not exists local_leases (
  lease_id    integer primary key,                   -- lease_id из Postgres
  kind        text    not null check (kind in ('work','reserve')),
  start_idx   integer not null check (start_idx >= 0),
  end_idx     integer not null,
  issued_upto integer not null,
  synced_upto integer not null,                      -- что уже подтверждено в Postgres
  closed      integer not null default 0 check (closed in (0,1)),
  check (end_idx > start_idx),
  check (issued_upto between start_idx and end_idx),
  check (synced_upto between start_idx and issued_upto)
);

-- Прогресс не должен откатываться
create trigger if not exists local_leases_monotonic
before update of issued_upto on local_leases
when new.issued_upto < old.issued_upto
begin
  select raise(abort, 'issued_upto cannot decrease');
end;

-- Исключения (exists_external / invalid_external) в SQLite не храним:
-- это отсортированный array('I') в RAM, грузится из Postgres при старте и раз в 10 минут.
