-- 001_schema.sql — таблицы. Supabase / PostgreSQL 15+. Идемпотентный.
-- Порядок применения: 001 -> 002 -> 003. Пароль роли в файлах НЕ хранится.

create schema if not exists snils;

-- 1. Состояние генератора: ровно одна строка ------------------------------
create table if not exists snils.generator_state (
  id             smallint    primary key default 1 check (id = 1),
  next_index     bigint      not null default 0 check (next_index >= 0),
  domain_size    bigint      not null check (domain_size > 0),
  domain_offset  bigint      not null check (domain_offset >= 0),
  seed_fp        text        not null check (length(seed_fp) >= 32),  -- HMAC/SHA-256 отпечаток, не сам seed
  feistel_rounds smallint    not null check (feistel_rounds between 4 and 16),
  created_at     timestamptz not null default now(),
  updated_at     timestamptz not null default now(),
  check (next_index <= domain_size),
  check (domain_offset + domain_size <= 1000000000)
);

-- 2. Аренды блоков индексов. БД физически не даёт им пересекаться ----------
--    kind='work'    рабочий блок, из него идёт выдача
--    kind='reserve' аварийный блок, арендуется заранее, пока БД жива;
--                   при недоступности БД выдача идёт ТОЛЬКО из него
create table if not exists snils.leases (
  lease_id    bigint      generated always as identity primary key,
  instance_id text        not null check (char_length(instance_id) <= 64),
  kind        text        not null default 'work' check (kind in ('work','reserve')),
  idx_range   int8range   not null check (not isempty(idx_range)),     -- [start, end)
  issued_upto bigint      not null,   -- до какого индекса точно дошли (на момент последнего flush)
  status      text        not null default 'open'
              check (status in ('open','closed','abandoned')),
  created_at  timestamptz not null default now(),
  updated_at  timestamptz not null default now(),
  check (lower(idx_range) >= 0),
  check (issued_upto >= lower(idx_range) and issued_upto <= upper(idx_range)),
  constraint leases_no_overlap exclude using gist (idx_range with &&)   -- без исключений, без 'conflict'
);
create index if not exists leases_open_idx    on snils.leases (updated_at) where status = 'open';
create index if not exists leases_created_idx on snils.leases (created_at);

-- 3. Задачи (аудит: кто что запросил) ---------------------------------------
create table if not exists snils.jobs (
  job_id          uuid        primary key,
  kind            text        not null check (kind in ('batch','run')),
  params          jsonb       not null default '{}'::jsonb,
  status          text        not null default 'queued'
                  check (status in ('queued','running','done','stopped','failed','expired')),
  requested       bigint      not null default 0 check (requested >= 0),
  generated       bigint      not null default 0 check (generated >= 0),
  lease_ids       bigint[]    not null default '{}',
  idempotency_key text        check (char_length(idempotency_key) <= 128),
  request_hash    text        check (char_length(request_hash) <= 128),
  error           text        check (char_length(error) <= 500),
  created_at      timestamptz not null default now(),
  finished_at     timestamptz
);
create index if not exists jobs_created_idx on snils.jobs (created_at);
create unique index if not exists jobs_idem_uq on snils.jobs (idempotency_key)
  where idempotency_key is not null;

-- 4. ОПЦИОНАЛЬНО: сами коды (STORE_CODES=audit|strict). Минимум полей ---------
create table if not exists snils.issued_codes (
  snils_body integer primary key check (snils_body between 0 and 999999999),
  created_on date    not null default current_date
);

-- 5. Справочник статусов (расширяется данными, без миграций) -----------------
create table if not exists snils.code_status_dict (
  status              text primary key check (status ~ '^[a-z][a-z0-9_]{1,31}$'),
  description         text    not null check (char_length(description) <= 200),
  excludes_generation boolean not null default false,
  requires_note       boolean not null default false,
  is_active           boolean not null default true,
  created_at          timestamptz not null default now()
);

insert into snils.code_status_dict (status, description, excludes_generation, requires_note) values
  ('accepted',         'Сторонняя система приняла код',                false, false),
  ('exists_external',  'Код уже есть в сторонней системе',             true,  false),
  ('invalid_external', 'Сторонняя система сочла код недействительным', true,  false),
  ('other',            'Свободный текст: не подошёл ни один статус',   false, true)
on conflict (status) do nothing;

-- 6. Метки кодов: только добавление ------------------------------------------
create table if not exists snils.code_marks (
  mark_id    bigint      generated always as identity primary key,
  snils_body integer     not null check (snils_body between 0 and 999999999),
  status     text        not null references snils.code_status_dict (status),
  note       text        check (char_length(note) <= 500),
  source     text        check (char_length(source) <= 64),
  created_at timestamptz not null default now()
);
create index if not exists code_marks_body_idx on snils.code_marks (snils_body, mark_id desc);

-- Текущий статус кода = последняя метка
create or replace view snils.code_status_current with (security_invoker = true) as
  select distinct on (snils_body) snils_body, mark_id, status, note, source, created_at
    from snils.code_marks
   order by snils_body, mark_id desc;
