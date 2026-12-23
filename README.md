# replaysql

Replay captured MySQL traffic on two servers and see what an upgrade changes: latency, plans, row locks, errors and results.

MySQL only today. It reads ProxySQL JSON logs and the MySQL slow query log.

Status: alpha. It has been tested in Docker with synthetic traffic, not in production.

## What it finds

This is part of a real report from `scripts/test-docker.sh`. The same 2,749 captured events ran on MySQL 8.0.41 and on 8.4.5, with a table of 100,000 rows and an index on `code(10)`:

> **SLOWER, PLAN CHANGED**: `update a set pad=? where code in (?, ...)`
>
> 160 executions. Median 0.71 ms to 206.15 ms (289.1x). p95 1.73 ms to 231.52 ms. Total 137.82 ms to 32.61 s.
>
> | Side | Table | Type | Key | Key length | Rows |
> |---|---|---|---|---|---|
> | base | a | range | k_code | 43 | 2 |
> | new | a | index | PRIMARY | 4 | 98940 |

Row lock waits went from 13 to 159. The same traffic on 8.4.13 showed no regression. Both ran on a busy laptop, so read the plan and the size of the change, not the exact times.

## How it works

1. ProxySQL or the MySQL slow query log records the traffic, with the values of prepared statements.
2. You restore the same backup on two or three servers, away from production.
3. `replay` sends the traffic to each server. Each captured session gets its own connection and keeps its order and pace.
4. `compare` matches the same executions on both sides and writes a Markdown report.

## Install

It needs Python 3.10 or later.

```bash
pip install replaysql
replaysql --version
```

## Capture

**Both logs hold real values from your queries.** Treat them like a copy of the database.

Take the backup as close as possible to the start of the capture.

| | ProxySQL | Slow query log |
|---|---|---|
| Prepared statements | replayed as prepared statements | replayed as text, with the values in place |
| Errors of the original run | yes | only with `log_slow_extra=ON`, and never syntax errors |
| Address of the source server | in the log | you give it with `--source` |

### ProxySQL

In the ProxySQL admin interface (tested with 3.0.14):

```sql
SET mysql-eventslog_filename='/var/lib/proxysql/events';
SET mysql-eventslog_format=2;
SET mysql-eventslog_stmt_parameters=1;
SET mysql-eventslog_default_log=1;
LOAD MYSQL VARIABLES TO RUNTIME;
```

Set `mysql-eventslog_default_log=0` and load the variables again when you have enough traffic.

### Slow query log

Tested with the file format of MySQL 8.0.41 and 8.4.13. On the source server, write down the current values first, then:

```sql
SET GLOBAL slow_query_log_file='/var/lib/mysql/replay.log';
SET GLOBAL log_slow_extra=ON;
SET GLOBAL log_slow_admin_statements=ON;
SET GLOBAL long_query_time=0;
SET GLOBAL slow_query_log=ON;
```

Check that `log_output` includes `FILE` and that `min_examined_row_limit` is 0. Without `log_slow_admin_statements`, `ALTER TABLE` and `CREATE INDEX` are missing from the log.

**This logs almost every statement.** It adds work to the server and the file can grow fast. Watch the disk, keep the capture short and put the old values back at the end.

`long_query_time` changes only for new connections. Connections that are already open, such as those of a pool, keep the old value until they reconnect.

With a higher `long_query_time` the capture is partial: `BEGIN`, `COMMIT` and fast writes are missing. `inspect` prints the fastest statement so you can check this.

## Replay and compare

```bash
export REPLAYSQL_PASSWORD=...
replaysql inspect events.*
replaysql replay events.* --host old-1 --user replay --allow-writes -o old-1.json
replaysql replay events.* --host old-2 --user replay --allow-writes -o old-2.json
replaysql replay events.* --host new --user replay --allow-writes -o new.json
replaysql compare old-1.json new.json --repeat old-2.json > report.md
```

For a slow log, `replay` also needs the address of the server it came from:

```bash
replaysql replay replay.log --source prod-db:3306 --host new --user replay -o new.json
```

`--repeat` takes a second replay on a server equal to the base, with the same version and the same `--allow-writes`. It is used as the noise level: latency must be worse than both, and a result or row count that already differs between those two is not reported. An error seen in the repeat is reported only when it is 2 times as frequent on the new server (`--ratio`). Use it: without it, small differences such as the time of a `COMMIT` can look like regressions. It lowers the noise but does not remove it. On a busy machine, equal servers can still look 2 times slower on short statements, in the median too. Run nothing else on the machine, and replay again before you trust a result with no plan change.

Replayed writes change the data. Restore the backup before you replay again on the same server.

Before each write, and before each read that uses `NOW()`, `CURDATE()` or a similar function, `replay` runs `SET TIMESTAMP` with the captured time. Every server then stores and returns the same time, and a filter such as `created_at > NOW() - INTERVAL 1 DAY` finds the rows it found in the capture. This is never part of the measured time, but it is one more round trip, so it can add delay to a session that is already behind the captured pace. Use `--server-clock` on every replay to turn it off.

A statement is slower when its median, or its p95 with 20 executions or more, grows by 2 times and by 1 ms. It needs 5 executions. With fewer, a slow statement is listed as `MAYBE SLOWER` and does not change the exit code. Change this with `--ratio`, `--min-ms` and `--min-count`.

`compare` exits with 0 when there is no regression, 1 when there is one and 2 on error. It also exits with 2 when a replay is incomplete, for example because the target ran out of connections, a connection was lost or you pressed Ctrl-C. `replay` does the same. `compare` also exits with 2 when every read and write failed on the base, because then nothing was tested. A statement that fails on both sides, with no error in the capture, is listed as `FAILED ON BOTH SIDES`. When none of its executions worked and there is no regression, `compare` exits with 2, because that statement was not tested. A changed plan alone is reported but is not a regression.

In each group of the report, the statement that added the most total time comes first. The total counts only the executions that worked on both sides. The report also lists the server settings that differ between the two servers, from a fixed list of settings that can change results, plans or latency, and shows when the repeat server is not configured like the base.

Different results count as a regression only when both replays were read-only. When writes are replayed, a read can run just before or just after a write of another session, so the difference is reported but does not change the exit code.

### Check a target first

`check` takes the same options as `replay` and does not run the capture. It exits with 2 when the target is not ready.

```bash
replaysql check events.* --host new --user replay --allow-writes
```

It reports the server version, TLS, a read-only server, the connections that the capture needs against those that are free, and privileges that the replay user should not have. It also runs `EXPLAIN` on one sample of each statement, so a missing table or grant appears before the replay. A statement that passes here can still fail in the replay.

### Replay a part of the capture

`inspect` shows the first and the last statement and the most sessions open at once. Use `--from` and `--to` to cut a window. `--to` is not included. A time without an offset is UTC.

```bash
replaysql replay events.* --from 2026-09-21T14:00:00Z --to 2026-09-21T14:10:00Z --host new --user replay -o new.json
```

- A transaction is kept or dropped whole, by the time of its first statement. A kept transaction can end after `--to`.
- The `SET` statements that a session ran before the window are sent when that session starts. Temporary tables and statements prepared with SQL before the window are not recreated.
- Take the backup as close as possible to `--from`. The writes before it are not replayed.
- `compare` refuses results from different windows.

### Stop slow statements

`--statement-timeout 30` stops each statement that runs for more than 30 seconds, reads and writes, and counts it as the error `timeout`. Without it, one bad plan can hold a session for hours. It uses one more connection, which sends `KILL QUERY`. `compare` refuses results with different limits.

### Verified TLS

Without `--ssl-ca`, the connection uses TLS when the server offers it, but the server is not verified. `--ssl-ca ca.pem` requires TLS and a valid certificate for the name in `--host`. The certificate authorities of the system are trusted too.

The certificates that MySQL makes by itself do not pass this check.

### Use in CI

`compare --json` prints the report as JSON, with the same exit code: 0 for no regression, 1 for a regression and 2 for an incomplete replay. `findings` holds everything in the report, so use the exit code or `verdict`, and filter on `regression`. Each finding has an `id` that stays the same between runs. `schema_version` changes when a field is removed or changes its meaning. The JSON holds table and column names, but not literal values.

## Safety

- Replay is read-only by default: writes are skipped and sessions are set to read only. `--allow-writes` turns this off.
- It refuses a target with the same address and port as a server in the capture. A slow log does not hold that address, so `replay` stops until you give it with `--source`. It also stops when that name does not resolve. This check cannot see through a tunnel, a proxy or another DNS name, so check the host yourself. If a server name in a ProxySQL log does not resolve on your machine, only the name is compared, and a note says so.
- It refuses TiDB and Vitess, which it finds by the version text of the server. This was tested with sample version texts, not with real servers.
- `EXPLAIN` can run a stored function that writes. `check` and `replay` undo this with `ROLLBACK`, which does not work for tables without transactions, such as MyISAM.
- A session that loses its connection stops. It does not continue on a new connection, because the rest of a transaction would run without its start.
- `CALL`, `KILL`, `SET GLOBAL`, `PREPARE ... FROM`, changes to accounts, roles, servers and resource groups, and other administrative statements never run. A statement that cannot be read with certainty, for example with an open quote, counts as a write.
- Give the replay user only the grants it needs. A read-only session does not stop `SET GLOBAL`, so this is your second protection.
- The password is read only from the environment.
- Reports and result files hold statements without their literal values. Table and column names stay. Only the owner can read the result file.

## Limits

- Unsigned integers in prepared statements, ProxySQL only: ProxySQL logs them as signed, so 200 can arrive as `-56`. The log does not say which one it was. If your negative values are really unsigned, use `--unsigned-ints`, which applies to all of them. The report counts these values.
- `FLOAT` and `DOUBLE` parameters, ProxySQL only: ProxySQL logs six decimals, so small digits can be lost. The report counts these too.
- Transactions that were open when the capture began are replayed without their first statements.
- Order is kept inside each session. Between sessions only the timing is kept, so lock conflicts can differ from run to run.
- A slow server delays the later statements of the same session.
- All sessions use one MySQL account.
- `SYSDATE()` ignores the captured time. A statement that reads `ROW_COUNT()`, `@@warning_count` or `@@error_count` gets no `SET` before it, because that would clear the value. It uses the last time set in its session, or the clock of the server, and its result is not compared when it depends on the time. A session that sets its own `timestamp` keeps it.
- A view, trigger or stored function can use `NOW()` without showing it in the statement. A read of this kind gets the last time set in its session, or the clock of the server.
- Each captured client session opens one connection. ProxySQL may have used fewer, so raise `max_connections` on the target if needed.
- A deadlock or lock timeout that happens only on the new server is reported as a new error, even if it was chance. Run the replay again to confirm.
- The client is one Python process. The report warns when the replay runs behind the captured pace and shows how much CPU the client used. In one run with 50 sessions of short reads, on a busy laptop with MySQL in Docker, it kept the pace at 500 statements per second and fell behind at 1,000 and above. Measure yours with a short window first.
- Slow query log: `PREPARE ... FROM` is skipped because the log drops its text. The statement run by `EXECUTE` is logged in full and is replayed.
- Slow query log: the format has no mark for the end of a statement, so a value can hold text that looks like another entry. When the end is not certain, the entries are skipped and counted. A statement with an open quote can take the entries after it with it.
- Slow query log: with `NO_BACKSLASH_ESCAPES`, a capture is read safely only when it shows a sign of that mode: its name, or a value that ends in a backslash. Without a sign, a crafted value that holds a slow log entry could still be replayed. Do not replay such a capture with `--allow-writes`. With a sign, many entries can be skipped.
- Slow query log: a connection reset is replayed as a `ROLLBACK`. Session variables and temporary tables are not cleared.
- Slow query log: a session without a default database is replayed with the last one written to the file, because the log does not show the difference.
- Slow query log: the time of each statement is the logged end minus its duration.
- Slow query log: MySQL 5.7, MariaDB, Percona Server and managed services such as RDS have not been tested. Entries in another format are skipped and counted.

## Tested versions

| Component | Versions |
|---|---|
| Target server | MySQL 8.0.41, 8.4.5 and 8.4.13 |
| ProxySQL log | ProxySQL 3.0.14 |
| Slow query log | MySQL 8.0.41 and 8.4.13 |
| Python | 3.10, 3.13 and 3.14 |
| MySQL Connector/Python | 9.0.0 and 26.10.0 |

All in Docker or on a laptop, with synthetic traffic.

## Similar tools

- [sql-replay](https://github.com/Bowen-Tang/sql-replay) replays MySQL and TiDB slow logs and compares response times and errors. It can also change the replay speed, which replaysql cannot.
- [sqlreplayer](https://github.com/luijianfie/sqlreplayer) reads the general log, the slow log or CSV and replays the statements on several servers.

replaysql also reads ProxySQL logs, which keep prepared statement parameters. It compares plans, row lock waits and result rows, and uses a second base server to measure noise. These notes come from the documentation of each project in December 2026, not from a benchmark.

## Development

```bash
uv sync
uv run ruff check . && uv run mypy && uv run pytest
bash scripts/test-docker.sh
bash scripts/test-slowlog.sh
bash scripts/test-fleet.sh
```

The first Docker test starts six MySQL servers and one ProxySQL. The second captures with the slow log and starts five MySQL servers. The third tests TLS, `check`, `--statement-timeout` and the time window on three MySQL servers. All remove them at the end. In the first, set `DISK=1` to keep the data on disk instead of in memory.

## License

MIT
