-- 002_functions.sql — вся запись идёт через функции.
-- Все функции SECURITY DEFINER с зафиксированным search_path: приложение
-- (роль snils_app) не имеет прямого INSERT/UPDATE/DELETE на таблицы.

-- ---------- Инициализация состояния (один раз) ----------------------------
create or replace function snils.init_state(
  p_size bigint, p_offset bigint, p_seed_fp text, p_rounds smallint)
returns table (o_next bigint, o_size bigint, o_offset bigint, o_seed_fp text, o_rounds smallint)
language plpgsql security definer set search_path = snils, pg_temp as $$
begin
  insert into generator_state (id, domain_size, domain_offset, seed_fp, feistel_rounds)
  values (1, p_size, p_offset, p_seed_fp, p_rounds)
  on conflict (id) do nothing;
  -- уже инициализировано с другими параметрами (другой seed/домен/раунды): отказ, не молчаливый возврат старого
  if exists (select 1 from generator_state s
              where s.id = 1
                and (s.domain_size is distinct from p_size or s.domain_offset is distinct from p_offset
                     or s.seed_fp is distinct from p_seed_fp or s.feistel_rounds is distinct from p_rounds)) then
    raise exception 'generator_state already initialised with different parameters';
  end if;
  return query
    select s.next_index, s.domain_size, s.domain_offset, s.seed_fp, s.feistel_rounds
      from generator_state s where s.id = 1;
end $$;

-- ---------- Аренда блока (work или reserve) --------------------------------
-- Предохранители против скомпрометированного приложения:
--   размер блока <= 200 000; не более 200 аренд за 10 минут.
create or replace function snils.lease_block(
  p_instance text, p_size bigint, p_kind text default 'work')
returns table (o_lease_id bigint, o_start bigint, o_end bigint,
               o_domain_size bigint, o_domain_offset bigint)
language plpgsql security definer set search_path = snils, pg_temp as $$
declare v_start bigint; v_end bigint; v_size bigint; v_off bigint; v_id bigint; v_recent int;
begin
  if p_size is null or p_size <= 0 or p_size > 200000 then
    raise exception 'p_size must be in 1..200000';
  end if;
  if p_kind not in ('work','reserve') then raise exception 'bad kind'; end if;

  select s.next_index, s.domain_size, s.domain_offset
    into v_start, v_size, v_off
    from generator_state s where s.id = 1 for update;      -- сериализация арендаторов
  if not found then
    raise exception 'generator_state is not initialised (call snils.init_state)';
  end if;

  select count(*) into v_recent from leases where created_at > now() - interval '10 minutes';
  if v_recent >= 200 then raise exception 'lease rate limit exceeded'; end if;

  if v_start >= v_size then return; end if;                -- пул исчерпан: 0 строк
  v_end := least(v_start + p_size, v_size);
  update generator_state set next_index = v_end, updated_at = now() where id = 1;
  insert into leases (instance_id, kind, idx_range, issued_upto)
       values (left(p_instance, 64), p_kind, int8range(v_start, v_end, '[)'), v_start)
    returning lease_id into v_id;
  return query select v_id, v_start, v_end, v_size, v_off;
end $$;

-- ---------- Пакетная запись прогресса (раз в N минут) ---------------------
-- issued_upto только растёт и не выходит за границу блока.
-- Статус: closed и abandoned обратно в open НЕ возвращаются. Открытая аренда
-- становится closed, если запрошено закрытие или выдан весь блок.
create or replace function snils.lease_progress(
  p_ids bigint[], p_upto bigint[], p_do_close boolean[])
returns integer
language plpgsql security definer set search_path = snils, pg_temp as $$
declare n integer;
begin
  if coalesce(array_length(p_ids,1),0) > 500 then raise exception 'too many leases'; end if;
  if coalesce(array_length(p_ids,1),0) <> coalesce(array_length(p_upto,1),0)
     or coalesce(array_length(p_ids,1),0) <> coalesce(array_length(p_do_close,1),0) then
    raise exception 'array length mismatch';
  end if;
  update leases l
     set issued_upto = least(upper(l.idx_range), greatest(l.issued_upto, v.upto)),
         status      = case
                         when l.status <> 'open' then l.status
                         when coalesce(v.do_close, false)
                              or least(upper(l.idx_range), greatest(l.issued_upto, v.upto))
                                 = upper(l.idx_range) then 'closed'
                         else 'open'
                       end,
         updated_at  = now()
    from unnest(p_ids, p_upto, p_do_close) as v(id, upto, do_close)
   where l.lease_id = v.id;
  get diagnostics n = row_count;
  return n;
end $$;

-- ---------- Задачи ---------------------------------------------------------
-- Идемпотентность: тот же ключ + тот же hash -> вернуть прежнюю задачу;
-- тот же ключ + другой hash -> 'conflict'.
create or replace function snils.create_job(
  p_job uuid, p_kind text, p_params jsonb, p_requested bigint,
  p_idem text default null, p_hash text default null)
returns jsonb
language plpgsql security definer set search_path = snils, pg_temp as $$
declare v record;
begin
  if p_idem is not null then
    select j.job_id, j.request_hash into v from jobs j where j.idempotency_key = p_idem;
    if found then
      if v.request_hash is not distinct from p_hash then
        return jsonb_build_object('result','replayed','job_id', v.job_id);
      end if;
      return jsonb_build_object('result','conflict');
    end if;
  end if;
  insert into jobs (job_id, kind, params, requested, idempotency_key, request_hash)
       values (p_job, p_kind, coalesce(p_params,'{}'::jsonb), p_requested, p_idem, p_hash);
  return jsonb_build_object('result','created','job_id', p_job);
exception when unique_violation then
  if p_idem is not null then
    select j.job_id into v from jobs j where j.idempotency_key = p_idem;
    return jsonb_build_object('result','replayed','job_id', v.job_id);
  end if;
  raise;
end $$;

create or replace function snils.job_update(
  p_job uuid, p_status text, p_generated bigint default null,
  p_lease_ids bigint[] default null, p_error text default null)
returns boolean
language plpgsql security definer set search_path = snils, pg_temp as $$
begin
  update jobs
     set status      = p_status,
         generated   = greatest(generated, coalesce(p_generated, generated)),
         lease_ids   = coalesce(p_lease_ids, lease_ids),
         error       = left(coalesce(p_error, error), 500),
         finished_at = case when p_status in ('done','stopped','failed','expired')
                            then coalesce(finished_at, now()) else finished_at end
   where job_id = p_job;
  return found;
end $$;

-- ---------- Метки ----------------------------------------------------------
-- Неизвестный статус не отбрасывается: становится 'other' с исходным текстом.
create or replace function snils.add_mark(
  p_body integer, p_status text, p_note text default null, p_source text default null)
returns jsonb
language plpgsql security definer set search_path = snils, pg_temp as $$
declare
  v_in text := lower(btrim(coalesce(p_status, '')));
  v_status text; v_req boolean;
  v_note text := nullif(btrim(coalesce(p_note, '')), '');
  v_normalized boolean := false;
  v_last record; v_id bigint;
  v_source text;
begin
  if p_body is null or p_body < 0 or p_body > 999999999 then
    raise exception 'code out of range';
  end if;
  -- переводы строк и управляющие символы в заметке убираем (log injection)
  v_note := nullif(btrim(regexp_replace(coalesce(v_note,''), '[[:cntrl:]]+', ' ', 'g')), '');
  -- то же для source
  v_source := left(nullif(btrim(regexp_replace(coalesce(p_source,''), '[[:cntrl:]]+', ' ', 'g')), ''), 64);

  if v_in <> '' then
    select d.status, d.requires_note into v_status, v_req
      from code_status_dict d where d.status = v_in and d.is_active;
  end if;

  if v_status is null then
    if v_in = '' and v_note is null then
      raise exception 'status or note is required';
    end if;
    v_normalized := (v_in <> '');
    if v_in <> '' then
      v_note := concat_ws(' | ', 'status=' || left(regexp_replace(v_in,'[[:cntrl:]]+',' ','g'), 64), v_note);
    end if;
    v_status := 'other';
    v_req := true;
  end if;

  v_note := left(v_note, 500);
  if v_req and v_note is null then
    raise exception 'status % requires a note', v_status;
  end if;

  select c.status, c.note into v_last from code_status_current c where c.snils_body = p_body;
  if found and v_last.status = v_status and v_last.note is not distinct from v_note then
    return jsonb_build_object('result','unchanged','status',v_status,'normalized',v_normalized);
  end if;

  insert into code_marks (snils_body, status, note, source)
       values (p_body, v_status, v_note, v_source)
    returning mark_id into v_id;
  return jsonb_build_object('result','created','mark_id',v_id,'status',v_status,'normalized',v_normalized);
end $$;

-- Пакет до 1000 меток: [{"code":123456789,"status":"...","note":"...","source":"..."}]
-- Ответ: счётчики + errors (первые 20) + items: по элементу на каждую входную метку
--   {i, result: created|unchanged|failed, status, normalized, error}
-- В error нет значений кодов: для своих ошибок (P0001) берётся наш текст, для
-- системных (например, неверное приведение типа) только sqlstate.
create or replace function snils.add_marks_batch(p_items jsonb)
returns jsonb
language plpgsql security definer set search_path = snils, pg_temp as $$
declare
  it jsonb; r jsonb; msg text;
  n_created int := 0; n_same int := 0; n_bad int := 0;
  errs jsonb := '[]'::jsonb; items jsonb := '[]'::jsonb; i int := 0;
begin
  if jsonb_typeof(p_items) <> 'array' then raise exception 'array expected'; end if;
  if jsonb_array_length(p_items) > 1000 then raise exception 'batch limit is 1000'; end if;
  for it in select * from jsonb_array_elements(p_items) loop
    i := i + 1;
    begin
      r := add_mark((it->>'code')::integer, it->>'status', it->>'note', it->>'source');
      if r->>'result' = 'created' then n_created := n_created + 1; else n_same := n_same + 1; end if;
      items := items || jsonb_build_object(
        'i', i, 'result', r->>'result', 'status', r->>'status',
        'normalized', (r->>'normalized')::boolean, 'error', null);
    exception when others then
      n_bad := n_bad + 1;
      if sqlstate = 'P0001' then
        msg := left(sqlerrm, 120);
      else
        msg := 'invalid item (sqlstate ' || sqlstate || ')';
      end if;
      if jsonb_array_length(errs) < 20 then
        errs := errs || jsonb_build_object('index', i, 'error', msg);
      end if;
      items := items || jsonb_build_object(
        'i', i, 'result', 'failed', 'status', null, 'normalized', null, 'error', msg);
    end;
  end loop;
  return jsonb_build_object('created', n_created, 'unchanged', n_same, 'failed', n_bad,
                            'errors', errs, 'items', items);
end $$;

-- Добавить/изменить статус справочника ('other' трогать нельзя)
create or replace function snils.upsert_status(
  p_status text, p_description text,
  p_excludes boolean default false, p_requires_note boolean default false,
  p_active boolean default true)
returns void
language plpgsql security definer set search_path = snils, pg_temp as $$
declare v text := lower(btrim(p_status));
begin
  if v = 'other' and (not p_active or not p_requires_note or p_excludes) then
    raise exception 'status "other" is a system status';
  end if;
  insert into code_status_dict (status, description, excludes_generation, requires_note, is_active)
       values (v, p_description, p_excludes, p_requires_note, p_active)
  on conflict (status) do update
     set description = excluded.description,
         excludes_generation = excluded.excludes_generation,
         requires_note = excluded.requires_note,
         is_active = excluded.is_active;
end $$;

-- ---------- Чтение ---------------------------------------------------------
-- Коды, которые генератор должен пропускать (грузится в RAM)
create or replace function snils.exclusion_codes()
returns setof integer
language sql stable security definer set search_path = snils, pg_temp as $$
  select c.snils_body
    from code_status_current c
    join code_status_dict d on d.status = c.status
   where d.excludes_generation
   order by 1;
$$;

-- Что было с индексом у нас: issued / leased / never
create or replace function snils.index_state(p_idx bigint)
returns text
language sql stable security definer set search_path = snils, pg_temp as $$
  select coalesce(
    (select case when p_idx < l.issued_upto then 'issued' else 'leased' end
       from leases l where l.idx_range @> p_idx limit 1),
    'never');
$$;

create or replace function snils.mark_stats()
returns jsonb
language sql stable security definer set search_path = snils, pg_temp as $$
  select jsonb_build_object(
    'total_marked_codes', (select count(*) from code_status_current),
    'by_status', coalesce((
        select jsonb_object_agg(status, n)
          from (select status, count(*) as n from code_status_current group by status) a), '{}'::jsonb),
    'by_range', coalesce((
        select jsonb_agg(jsonb_build_object('range', rng, 'status', status, 'n', n))
          from (select case when snils_body > 1001998 then 'checked' else 'unchecked' end as rng,
                       status, count(*) as n
                  from code_status_current group by 1, 2) b), '[]'::jsonb));
$$;

-- ---------- Вторая стена (опционально) ------------------------------------
create or replace function snils.claim_codes(p_codes int[])
returns int[]
language plpgsql security definer set search_path = snils, pg_temp as $$
declare r int[];
begin
  if coalesce(array_length(p_codes,1),0) > 50000 then raise exception 'too many codes'; end if;
  with ins as (
    insert into issued_codes (snils_body)
    select distinct c from unnest(p_codes) as c
    on conflict (snils_body) do nothing
    returning snils_body)
  select coalesce(array_agg(snils_body), '{}'::int[]) into r from ins;
  return r;
end $$;

-- ---------- Самопроверка: старт сервиса и раз в 10 минут ------------------
create or replace function snils.audit()
returns jsonb
language plpgsql security definer set search_path = snils, pg_temp as $$
declare
  v_next bigint; v_size bigint; v_max bigint; v_open bigint; v_over bigint;
  v_beyond bigint; v_codes bigint; v_db bigint;
begin
  select s.next_index, s.domain_size into v_next, v_size from generator_state s where s.id = 1;
  select coalesce(max(upper(idx_range)), 0), count(*) filter (where status = 'open')
    into v_max, v_open from leases;
  select count(*) into v_over
    from leases a join leases b on a.lease_id < b.lease_id and a.idx_range && b.idx_range;
  select count(*) into v_beyond from leases where upper(idx_range) > v_size;
  select greatest(reltuples, 0)::bigint into v_codes from pg_class where oid = 'snils.issued_codes'::regclass;
  v_db := pg_database_size(current_database());
  return jsonb_build_object(
    'ok', coalesce(v_next >= v_max and v_over = 0 and v_beyond = 0, false),
    'next_index', v_next, 'domain_size', v_size, 'max_leased', v_max,
    'overlaps', v_over, 'beyond_domain', v_beyond, 'open_leases', v_open,
    'codes_estimate', v_codes, 'db_mb', round(v_db / 1048576.0, 1));
end $$;

-- ---------- Уборка ---------------------------------------------------------
-- 1) Открытые аренды, где выдан весь блок (issued_upto = upper), -> closed.
-- 2) Просроченные открытые аренды -> abandoned: неиспользованные индексы сгорают
--    и НИКОГДА не выдаются повторно (счётчик только растёт).
-- 3) Задачи queued/running старше 1 часа -> failed ('process lost').
-- 4) Старые задачи (и, если задано, issued_codes) удаляются.
-- Нижние границы защищают от вызова скомпрометированным приложением.
create or replace function snils.janitor(
  p_stale interval default '30 minutes',
  p_jobs_keep interval default '30 days',
  p_codes_keep interval default null)
returns jsonb
language plpgsql security definer set search_path = snils, pg_temp as $$
declare n_closed bigint; n_aband bigint; n_lost bigint; n_jobs bigint; n_codes bigint := 0;
begin
  if p_stale is null or p_stale < interval '5 minutes' then
    raise exception 'p_stale must be >= 5 minutes';
  end if;
  if p_jobs_keep is null or p_jobs_keep < interval '1 day' then
    raise exception 'p_jobs_keep must be >= 1 day';
  end if;
  if p_codes_keep is not null and p_codes_keep < interval '7 days' then
    raise exception 'p_codes_keep must be NULL or >= 7 days';
  end if;

  update leases set status = 'closed', updated_at = now()
   where status = 'open' and issued_upto = upper(idx_range);
  get diagnostics n_closed = row_count;

  update leases set status = 'abandoned', updated_at = now()
   where status = 'open' and updated_at < now() - p_stale;
  get diagnostics n_aband = row_count;

  update jobs set status = 'failed', error = 'process lost', finished_at = now()
   where status in ('queued','running') and created_at < now() - interval '1 hour';
  get diagnostics n_lost = row_count;

  delete from jobs where created_at < now() - p_jobs_keep;
  get diagnostics n_jobs = row_count;

  if p_codes_keep is not null then
    delete from issued_codes where created_on < (now() - p_codes_keep)::date;
    get diagnostics n_codes = row_count;
  end if;
  return jsonb_build_object('closed_leases', n_closed, 'abandoned_leases', n_aband,
                            'jobs_failed', n_lost, 'jobs_deleted', n_jobs,
                            'codes_deleted', n_codes);
end $$;
