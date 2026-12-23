create database t; use t;
create table a(id int primary key auto_increment, code varchar(200), st tinyint, dt datetime,
  pad varchar(100), key k_code(code(10)), key k_st_dt(st,dt)) charset utf8mb4;
set session cte_max_recursion_depth=200000;
insert into a(code,st,dt,pad)
  with recursive s(n) as (select 1 union all select n+1 from s where n<100000)
  select concat(md5(n),md5(n+1)),n%5,'2026-01-01'+interval n minute,repeat('x',80) from s;
create table balance(id int primary key, v int not null);
insert into balance select id,1000 from a where id<=10;
create table x(id int primary key auto_increment, i bigint unsigned, n bigint, f double,
  s varchar(50), b blob, dt datetime(6), da date, ti time(6), de decimal(20,5)) charset utf8mb4;
create table stamp(id int primary key auto_increment, at datetime(6) default current_timestamp(6));
analyze table a;
