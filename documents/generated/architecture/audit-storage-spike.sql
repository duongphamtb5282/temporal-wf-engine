drop schema if exists spike cascade; create schema spike; set search_path=spike;
-- A: current shape, one row per step attempt
create table a_step (id bigserial primary key, run_id uuid not null, branch_key varchar(100) not null default '',
 step_key varchar(64) not null, kind varchar(12) not null default 'FORWARD', attempt int not null default 1,
 status varchar(10) not null, error_category varchar(20) not null default '', error_code varchar(100) not null default '',
 http_status int, duration_ms int not null default 0, retry_delay_ms int, next_step_key varchar(64) not null default '',
 created_at timestamptz not null default now());
create unique index a_uq on a_step(run_id, branch_key, step_key, kind, attempt);
create index a_run on a_step(run_id);
-- runs ids
create table runs as select gen_random_uuid() as id, g as n, now() - (g||' seconds')::interval as created_at from generate_series(1,100000) g;
insert into a_step(run_id, step_key, status, http_status, duration_ms, next_step_key, created_at)
 select r.id, 'step_number_'||s, 'SUCCEEDED', case when s%2=0 then 200 end, 20+s, 'step_number_'||(s+1), r.created_at
 from runs r, generate_series(1,8) s;
-- C1: sealed audit, one row per execution, verbose jsonb objects
create table c1 (run_id uuid primary key, created_at timestamptz not null, flow_id int, version_id int, outcome smallint, status smallint, duration_ms int, digest bytea, steps jsonb);
insert into c1 select r.id, r.created_at, 7, 3, 1, 1, 400, decode(md5(r.id::text)||md5(r.n::text),'hex'),
 (select jsonb_agg(jsonb_build_object('step','step_number_'||s,'attempt',1,'status','SUCCEEDED','http',case when s%2=0 then 200 end,'ms',20+s,'next','step_number_'||(s+1))) from generate_series(1,8) s) from runs r;
-- C2: compact jsonb arrays [step_idx, attempt, status, ms, http, err]
create table c2 (like c1 including defaults);
alter table c2 add primary key (run_id);
insert into c2 select r.id, r.created_at, 7, 3, 1, 1, 400, decode(md5(r.id::text)||md5(r.n::text),'hex'),
 (select jsonb_agg(jsonb_build_array(s,1,1,20+s,case when s%2=0 then 200 else 0 end,0)) from generate_series(1,8) s) from runs r;
-- C3: packed bytea 12 bytes per step
create table c3 (run_id uuid primary key, created_at timestamptz not null, flow_id int, version_id int, outcome smallint, status smallint, duration_ms int, digest bytea, steps bytea);
insert into c3 select r.id, r.created_at, 7, 3, 1, 1, 400, decode(md5(r.id::text)||md5(r.n::text),'hex'), decode(repeat('0102030405060708090a0b0c',8),'hex') from runs r;
analyze;
select 'A step rows' as what, count(*) rows, pg_size_pretty(pg_table_size('a_step')) heap, pg_size_pretty(pg_indexes_size('a_step')) idx, pg_size_pretty(pg_total_relation_size('a_step')) total, round(pg_total_relation_size('a_step')::numeric/100000) bytes_per_execution from a_step
union all select 'C1 verbose jsonb', count(*), pg_size_pretty(pg_table_size('c1')), pg_size_pretty(pg_indexes_size('c1')), pg_size_pretty(pg_total_relation_size('c1')), round(pg_total_relation_size('c1')::numeric/100000) from c1
union all select 'C2 compact jsonb', count(*), pg_size_pretty(pg_table_size('c2')), pg_size_pretty(pg_indexes_size('c2')), pg_size_pretty(pg_total_relation_size('c2')), round(pg_total_relation_size('c2')::numeric/100000) from c2
union all select 'C3 packed bytea', count(*), pg_size_pretty(pg_table_size('c3')), pg_size_pretty(pg_indexes_size('c3')), pg_size_pretty(pg_total_relation_size('c3')), round(pg_total_relation_size('c3')::numeric/100000) from c3;
select avg(pg_column_size(steps))::int c1_steps_bytes from c1; select avg(pg_column_size(steps))::int c2_steps_bytes from c2; select avg(pg_column_size(steps))::int c3_steps_bytes from c3;
