-- smoke_test.sql — самопроверка SQL. ЗАПУСКАТЬ ТОЛЬКО НА ТЕСТОВОМ ПРОЕКТЕ Supabase
-- (SQL Editor, роль postgres), после 001 -> 002 -> 003.
-- Всё выполняется в одной транзакции и откатывается (rollback) в конце:
-- в базе ничего не остаётся. Результат: таблица OK / FAIL по каждой проверке.
-- Если в generator_state уже есть строка, тест использует её (и откатывает свои аренды).
-- Не запускать на боевой БД: аренды берутся из реального счётчика (до отката).

begin;

create temp table smoke_results (n serial, name text, ok boolean, detail text);
create function pg_temp.chk(p_name text, p_ok boolean, p_detail text default null)
returns void language sql as $f$
  insert into smoke_results (name, ok, detail) values (p_name, coalesce(p_ok, false), p_detail);
$f$;

do $t$
declare
  l1 record; l2 record; l3 record; l4 record; l5 record; l6 record;
  j jsonb; r jsonb; v_st text; v_cnt int; v_upto bigint; v_src text; v_err text;
  v_ins boolean := false; v_upd boolean := false; v_del boolean := false;
  v_sel boolean := false; v_fn boolean := false;
  v_role boolean := false; v_rolemsg text; v_init boolean := false;
begin
  -- подготовка --------------------------------------------------------------
  begin   -- если в generator_state уже есть строка с другими параметрами, тест использует её
    perform snils.init_state(998998001, 1001999, repeat('a', 64), 8::smallint);
  exception when raise_exception then null;
  end;
  v_init := false;
  begin
    perform snils.init_state(998998001, 1001999, repeat('b', 64), 8::smallint);
  exception when raise_exception then v_init := true;
  end;
  perform pg_temp.chk('init_state: другой seed отклоняется', v_init);

  -- 1. две последовательные аренды не пересекаются ---------------------------
  select * into l1 from snils.lease_block('smoke', 100, 'work');
  select * into l2 from snils.lease_block('smoke', 100, 'work');
  perform pg_temp.chk('lease: две аренды не пересекаются',
    l1.o_end <= l2.o_start and not (int8range(l1.o_start, l1.o_end) && int8range(l2.o_start, l2.o_end)),
    format('%s-%s и %s-%s', l1.o_start, l1.o_end, l2.o_start, l2.o_end));

  begin
    insert into snils.leases (instance_id, idx_range, issued_upto)
    values ('smoke', int8range(l1.o_start, l1.o_start + 1), l1.o_start);
    perform pg_temp.chk('exclusion constraint: пересечение запрещено', false, 'вставка прошла');
  exception when exclusion_violation then
    perform pg_temp.chk('exclusion constraint: пересечение запрещено', true, null);
  end;

  -- 2. next_index не уменьшается; параметры состояния неизменны ----------------
  begin
    update snils.generator_state set next_index = next_index - 1 where id = 1;
    perform pg_temp.chk('триггер: next_index не уменьшается', false, 'update прошёл');
  exception when others then
    perform pg_temp.chk('триггер: next_index не уменьшается', sqlerrm like '%cannot decrease%', sqlerrm);
  end;
  begin
    update snils.generator_state set domain_offset = domain_offset + 1 where id = 1;
    perform pg_temp.chk('триггер: параметры состояния неизменны', false, 'update прошёл');
  exception when others then
    perform pg_temp.chk('триггер: параметры состояния неизменны', sqlerrm like '%immutable%', sqlerrm);
  end;
  begin
    delete from snils.generator_state;
    perform pg_temp.chk('триггер: состояние нельзя удалить', false, 'delete прошёл');
  exception when others then
    perform pg_temp.chk('триггер: состояние нельзя удалить', sqlerrm like '%forbidden%', sqlerrm);
  end;

  -- 3. issued_upto не уменьшается ------------------------------------------------
  perform snils.lease_progress(array[l1.o_lease_id], array[l1.o_start + 50], array[false]);
  perform snils.lease_progress(array[l1.o_lease_id], array[l1.o_start + 10], array[false]);
  select issued_upto into v_upto from snils.leases where lease_id = l1.o_lease_id;
  perform pg_temp.chk('lease_progress: меньшее значение не уменьшает issued_upto',
    v_upto = l1.o_start + 50, v_upto::text);
  begin
    update snils.leases set issued_upto = l1.o_start + 10 where lease_id = l1.o_lease_id;
    perform pg_temp.chk('триггер: issued_upto не уменьшается', false, 'update прошёл');
  exception when others then
    perform pg_temp.chk('триггер: issued_upto не уменьшается', sqlerrm like '%cannot decrease%', sqlerrm);
  end;
  begin
    update snils.leases set idx_range = int8range(0, 5) where lease_id = l1.o_lease_id;
    perform pg_temp.chk('триггер: диапазон аренды неизменен', false, 'update прошёл');
  exception when others then
    perform pg_temp.chk('триггер: диапазон аренды неизменен', sqlerrm like '%immutable%', sqlerrm);
  end;
  begin
    delete from snils.leases where lease_id = l1.o_lease_id;
    perform pg_temp.chk('триггер: аренду нельзя удалить', false, 'delete прошёл');
  exception when others then
    perform pg_temp.chk('триггер: аренду нельзя удалить', sqlerrm like '%forbidden%', sqlerrm);
  end;

  -- 4. закрытая аренда не переоткрывается; полный блок закрывается --------------
  select * into l3 from snils.lease_block('smoke', 10, 'work');
  perform snils.lease_progress(array[l3.o_lease_id], array[l3.o_end], array[true]);
  perform snils.lease_progress(array[l3.o_lease_id], array[l3.o_end], array[false]);
  select status into v_st from snils.leases where lease_id = l3.o_lease_id;
  perform pg_temp.chk('lease_progress: closed не переоткрывается', v_st = 'closed', v_st);

  select * into l4 from snils.lease_block('smoke', 10, 'work');
  perform snils.lease_progress(array[l4.o_lease_id], array[l4.o_end], array[false]);
  select status into v_st from snils.leases where lease_id = l4.o_lease_id;
  perform pg_temp.chk('lease_progress: выдан весь блок -> closed', v_st = 'closed', v_st);

  -- 5. нижние границы janitor ------------------------------------------------------
  begin perform snils.janitor('0 seconds');
    perform pg_temp.chk('janitor: p_stale < 5 min отклонён', false, 'прошло');
  exception when others then
    perform pg_temp.chk('janitor: p_stale < 5 min отклонён', sqlerrm like '%p_stale%', sqlerrm); end;
  begin perform snils.janitor('30 minutes', '0 days');
    perform pg_temp.chk('janitor: p_jobs_keep < 1 day отклонён', false, 'прошло');
  exception when others then
    perform pg_temp.chk('janitor: p_jobs_keep < 1 day отклонён', sqlerrm like '%p_jobs_keep%', sqlerrm); end;
  begin perform snils.janitor('30 minutes', '30 days', '0 seconds');
    perform pg_temp.chk('janitor: p_codes_keep=0 отклонён', false, 'прошло');
  exception when others then
    perform pg_temp.chk('janitor: p_codes_keep=0 отклонён', sqlerrm like '%p_codes_keep%', sqlerrm); end;
  begin perform snils.janitor('30 minutes', '30 days', '3 days');
    perform pg_temp.chk('janitor: p_codes_keep=3 days отклонён', false, 'прошло');
  exception when others then
    perform pg_temp.chk('janitor: p_codes_keep=3 days отклонён', sqlerrm like '%p_codes_keep%', sqlerrm); end;
  begin
    j := snils.janitor();
    perform pg_temp.chk('janitor: вызов по умолчанию работает', (j->>'closed_leases') is not null, j::text);
    j := snils.janitor('30 minutes', '30 days', '7 days');
    perform pg_temp.chk('janitor: p_codes_keep=7 days допустим', (j->>'codes_deleted') is not null, j::text);
  exception when others then
    perform pg_temp.chk('janitor: корректные параметры допустимы', false, sqlerrm);
  end;

  -- 6. janitor: closed / abandoned / process lost -----------------------------------
  select * into l5 from snils.lease_block('smoke', 10, 'work');
  update snils.leases set issued_upto = upper(idx_range) where lease_id = l5.o_lease_id;  -- полный, но open
  select * into l6 from snils.lease_block('smoke', 10, 'work');
  update snils.leases set updated_at = now() - interval '2 hours' where lease_id = l6.o_lease_id;
  perform snils.create_job('00000000-0000-0000-0000-0000000000a1'::uuid, 'run', '{}'::jsonb, 5);
  update snils.jobs set status = 'running', created_at = now() - interval '2 hours'
   where job_id = '00000000-0000-0000-0000-0000000000a1'::uuid;
  j := snils.janitor();
  select status into v_st from snils.leases where lease_id = l5.o_lease_id;
  perform pg_temp.chk('janitor: полностью выданный open -> closed', v_st = 'closed', v_st);
  select status into v_st from snils.leases where lease_id = l6.o_lease_id;
  perform pg_temp.chk('janitor: просроченный неполный -> abandoned', v_st = 'abandoned', v_st);
  select status, error into v_st, v_err from snils.jobs
   where job_id = '00000000-0000-0000-0000-0000000000a1'::uuid;
  perform pg_temp.chk('janitor: зависшая задача -> failed (process lost)',
    v_st = 'failed' and v_err = 'process lost', coalesce(v_st,'?') || '/' || coalesce(v_err,'?'));

  -- 7. add_marks_batch возвращает items; ошибки без значений кодов ---------------------
  r := snils.add_marks_batch(jsonb_build_array(
    jsonb_build_object('code', 900000001, 'status', 'accepted'),
    jsonb_build_object('code', 900000002, 'status', 'other'),
    jsonb_build_object('code', 'abc777', 'status', 'accepted')));
  perform pg_temp.chk('batch: items по каждому элементу', jsonb_array_length(r->'items') = 3, r::text);
  perform pg_temp.chk('batch: счётчики created=1 failed=2',
    (r->>'created')::int = 1 and (r->>'failed')::int = 2, r::text);
  perform pg_temp.chk('batch: элемент 1 created, элемент 2 failed (other без note)',
    r->'items'->0->>'result' = 'created' and r->'items'->1->>'result' = 'failed'
    and (r->'items'->1->>'error') is not null, r::text);
  perform pg_temp.chk('batch: в error нет значения кода',
    position('abc777' in coalesce(r->'items'->2->>'error', '')) = 0
    and (r->'items'->2->>'error') is not null, coalesce(r->'items'->2->>'error', 'null'));

  -- 8. add_mark: управляющие символы убираются и из source; метки append-only --------------
  perform snils.add_mark(900000003, 'accepted', null, E'a\nb\tc');
  select source into v_src from snils.code_marks where snils_body = 900000003;
  perform pg_temp.chk('add_mark: управляющие символы в source заменены', v_src = 'a b c', coalesce(v_src, 'null'));
  begin
    update snils.code_marks set note = 'x' where snils_body = 900000003;
    perform pg_temp.chk('триггер: метки append-only', false, 'update прошёл');
  exception when others then
    perform pg_temp.chk('триггер: метки append-only', sqlerrm like '%append-only%', sqlerrm);
  end;

  -- 9. роль snils_app: только SELECT и EXECUTE -------------------------------------------------
  begin
    execute 'set local role snils_app';
    v_role := true;
  exception when others then
    v_role := false; v_rolemsg := sqlerrm;
  end;
  if not v_role then
    perform pg_temp.chk('snils_app: переключение роли для проверки прав', false,
      coalesce(v_rolemsg, '?') || ' — выполните: grant snils_app to postgres;  и запустите заново');
  else
    begin select count(*) into v_cnt from snils.leases; v_sel := true;
    exception when others then v_sel := false; end;
    begin perform snils.audit(); v_fn := true;
    exception when others then v_fn := false; end;
    begin insert into snils.code_marks (snils_body, status) values (1, 'accepted'); v_ins := true;
    exception when insufficient_privilege then v_ins := false; end;
    begin update snils.leases set status = 'closed'; v_upd := true;
    exception when insufficient_privilege then v_upd := false; end;
    begin delete from snils.jobs; v_del := true;
    exception when insufficient_privilege then v_del := false; end;
    execute 'reset role';
    perform pg_temp.chk('snils_app: SELECT разрешён', v_sel, null);
    perform pg_temp.chk('snils_app: EXECUTE функций разрешён', v_fn, null);
    perform pg_temp.chk('snils_app: INSERT запрещён', not v_ins, null);
    perform pg_temp.chk('snils_app: UPDATE запрещён', not v_upd, null);
    perform pg_temp.chk('snils_app: DELETE запрещён', not v_del, null);
  end if;

  -- 10. audit -----------------------------------------------------------------------------------------
  j := snils.audit();
  perform pg_temp.chk('audit: ok = true', (j->>'ok')::boolean, j::text);
end
$t$;

select n, name, case when ok then 'OK' else 'FAIL' end as result, detail
  from smoke_results order by n;
select count(*) filter (where not ok) as fails, count(*) as total from smoke_results;

rollback;
