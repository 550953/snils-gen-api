-- 003_security.sql — триггеры-замки, роль приложения, права, RLS.
-- ПАРОЛЬ РОЛИ ЗДЕСЬ НЕ ЗАДАЁТСЯ. После запуска выполни ОТДЕЛЬНО, вручную, в SQL Editor:
--     alter role snils_app with password '<длинный случайный пароль>';
-- Приложение входит через pooler как  snils_app.<project-ref>

-- 1. Замки на уровне БД ------------------------------------------------------
create or replace function snils.guard_state() returns trigger
language plpgsql set search_path = snils, pg_temp as $$
begin
  if new.next_index < old.next_index then
    raise exception 'next_index cannot decrease';
  end if;
  if (new.seed_fp, new.domain_size, new.domain_offset, new.feistel_rounds)
     is distinct from (old.seed_fp, old.domain_size, old.domain_offset, old.feistel_rounds) then
    raise exception 'generator_state parameters are immutable';
  end if;
  return new;
end $$;
drop trigger if exists generator_state_guard on snils.generator_state;
create trigger generator_state_guard before update on snils.generator_state
  for each row execute function snils.guard_state();

create or replace function snils.guard_leases() returns trigger
language plpgsql set search_path = snils, pg_temp as $$
begin
  if new.idx_range <> old.idx_range or new.kind <> old.kind or new.lease_id <> old.lease_id then
    raise exception 'lease range/kind is immutable';
  end if;
  if new.issued_upto < old.issued_upto then
    raise exception 'issued_upto cannot decrease';
  end if;
  return new;
end $$;
drop trigger if exists leases_guard on snils.leases;
create trigger leases_guard before update on snils.leases
  for each row execute function snils.guard_leases();

-- Нельзя удалять ни состояние, ни аренды (история = гарантия уникальности)
create or replace function snils.forbid_delete() returns trigger
language plpgsql set search_path = snils, pg_temp as $$
begin raise exception 'delete from % is forbidden', tg_table_name; end $$;
drop trigger if exists generator_state_nodelete on snils.generator_state;
create trigger generator_state_nodelete before delete on snils.generator_state
  for each row execute function snils.forbid_delete();
drop trigger if exists leases_nodelete on snils.leases;
create trigger leases_nodelete before delete on snils.leases
  for each row execute function snils.forbid_delete();

-- Метки: только добавление
create or replace function snils.forbid_change() returns trigger
language plpgsql set search_path = snils, pg_temp as $$
begin raise exception '% is append-only', tg_table_name; end $$;
drop trigger if exists code_marks_append_only on snils.code_marks;
create trigger code_marks_append_only before update or delete on snils.code_marks
  for each row execute function snils.forbid_change();

-- 2. Роль приложения -----------------------------------------------------------
do $$ begin
  if not exists (select 1 from pg_roles where rolname = 'snils_app') then
    create role snils_app login;               -- без пароля: задаётся вручную
  end if;
end $$;

alter role snils_app connection limit 5;
alter role snils_app set statement_timeout = '15s';
alter role snils_app set lock_timeout = '5s';
alter role snils_app set idle_in_transaction_session_timeout = '30s';
alter role snils_app set search_path = pg_catalog;      -- ничего лишнего не резолвится

-- 3. Права: чтение таблиц, запись ТОЛЬКО через функции -----------------------------
revoke all on schema snils from public;
do $$ begin
  if exists (select 1 from pg_roles where rolname = 'anon') then
    revoke all on schema snils from anon;
    revoke all on all tables    in schema snils from anon;
    revoke all on all functions in schema snils from anon;
  end if;
  if exists (select 1 from pg_roles where rolname = 'authenticated') then
    revoke all on schema snils from authenticated;
    revoke all on all tables    in schema snils from authenticated;
    revoke all on all functions in schema snils from authenticated;
  end if;
end $$;

revoke all on all tables    in schema snils from public;
revoke all on all functions in schema snils from public;
alter default privileges in schema snils revoke execute on functions from public;

grant usage on schema snils to snils_app;
revoke all on all tables in schema snils from snils_app;
grant select on snils.generator_state, snils.leases, snils.jobs, snils.issued_codes,
                snils.code_status_dict, snils.code_marks, snils.code_status_current
  to snils_app;

-- служебные функции-триггеры приложению не нужны
grant execute on function
  snils.init_state(bigint, bigint, text, smallint),
  snils.lease_block(text, bigint, text),
  snils.lease_progress(bigint[], bigint[], boolean[]),
  snils.create_job(uuid, text, jsonb, bigint, text, text),
  snils.job_update(uuid, text, bigint, bigint[], text),
  snils.add_mark(integer, text, text, text),
  snils.add_marks_batch(jsonb),
  snils.upsert_status(text, text, boolean, boolean, boolean),
  snils.exclusion_codes(),
  snils.index_state(bigint),
  snils.mark_stats(),
  snils.claim_codes(int[]),
  snils.audit(),
  snils.janitor(interval, interval, interval)
  to snils_app;

-- 4. RLS как второй замок: читать может только snils_app -----------------------------
do $$ declare t text; begin
  foreach t in array array['generator_state','leases','jobs','issued_codes','code_status_dict','code_marks'] loop
    execute format('alter table snils.%I enable row level security', t);
    execute format('drop policy if exists app_read on snils.%I', t);
    execute format('create policy app_read on snils.%I for select to snils_app using (true)', t);
  end loop;
end $$;
