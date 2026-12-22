# replaysql

Replay captured MySQL traffic on two servers and see what an upgrade changes: latency, plans, row locks, errors and results.

MySQL only today, captured with ProxySQL.

Status: alpha. It has been tested in Docker with synthetic traffic, not in production.

## What it finds

This is part of a real report from `scripts/test-docker.sh`. The same 2,745 captured events ran on MySQL 8.0.41 and on 8.4.5, with a table of 100,000 rows and an index on `code(10)`:

> **SLOWER, PLAN CHANGED**: `update a set pad=? where code in (?, ...)`
>
> 160 executions. Median 0.36 ms to 115.12 ms (316.3x).
>
> | Side | Table | Type | Key | Key length | Rows |
> |---|---|---|---|---|---|
> | base | a | range | k_code | 43 | 2 |
> | new | a | index | PRIMARY | 4 | 98940 |

Row lock waits went from 40 to 160. The same traffic on 8.4.13 showed no regression.

## How it works

1. ProxySQL writes the traffic to a JSON log, with the parameters of prepared statements.
2. You restore the same backup on two or three servers, away from production.
3. `replay` sends the traffic to each server. Each captured session gets its own connection and keeps its order and pace.
4. `compare` matches the same executions on both sides and writes a Markdown report.

## Install

It needs Python 3.10 or later. It is not on PyPI yet.

```bash
uv sync
uv run replaysql --version
```

## Capture

In the ProxySQL admin interface (tested with 3.0.14):

```sql
SET mysql-eventslog_filename='/var/lib/proxysql/events';
SET mysql-eventslog_format=2;
SET mysql-eventslog_stmt_parameters=1;
SET mysql-eventslog_default_log=1;
LOAD MYSQL VARIABLES TO RUNTIME;
```

**The log holds real values from your queries.** Treat it like a copy of the database. Set `mysql-eventslog_default_log=0` and load the variables again when you have enough traffic.

Take the backup as close as possible to the start of the capture.

## Replay and compare

```bash
export REPLAYSQL_PASSWORD=...
replaysql inspect events.*
replaysql replay events.* --host old-1 --user replay --allow-writes -o old-1.json
replaysql replay events.* --host old-2 --user replay --allow-writes -o old-2.json
replaysql replay events.* --host new --user replay --allow-writes -o new.json
replaysql compare old-1.json new.json --repeat old-2.json > report.md
```

`--repeat` takes a second replay on a server equal to the base. It is used as the noise level: latency must be worse than both, and a result, row count or error that already differs between those two is not reported. Use it: without it, small differences such as the time of a `COMMIT` can look like regressions. It lowers the noise but does not remove it.

Replayed writes change the data. Restore the backup before you replay again on the same server.

A statement is slower when its median, or its p95 with 20 executions or more, grows by 2 times and by 1 ms. It needs 5 executions. With fewer, a slow statement is listed as `MAYBE SLOWER` and does not change the exit code. Change this with `--ratio`, `--min-ms` and `--min-count`.

`compare` exits with 0 when there is no regression, 1 when there is one and 2 on error. It also exits with 2 when a replay is incomplete, for example because the target ran out of connections. `replay` does the same. A changed plan alone is reported but is not a regression.

Different results count as a regression only when both replays were read-only. When writes are replayed, a read can run just before or just after a write of another session, so the difference is reported but does not change the exit code.

## Safety

- Replay is read-only by default: writes are skipped and sessions are set to read only. `--allow-writes` turns this off.
- It refuses a target with the same address and port as a server in the capture. This cannot see through a tunnel, a proxy or another DNS name, so check the host yourself.
- `CALL`, `KILL`, `SET GLOBAL`, account changes and other administrative statements never run.
- The password is read only from the environment.
- Reports and result files hold statements without their literal values. Table and column names stay.

## Limits

- Unsigned integers in prepared statements: ProxySQL logs them as signed, so 200 can arrive as `-56`. The log does not say which one it was. If your negative values are really unsigned, use `--unsigned-ints`, which applies to all of them. The report counts these values.
- `FLOAT` and `DOUBLE` parameters: ProxySQL logs six decimals, so small digits can be lost. The report counts these too.
- Transactions that were open when the capture began are replayed without their first statements.
- Order is kept inside each session. Between sessions only the timing is kept, so lock conflicts can differ from run to run.
- A slow server delays the later statements of the same session.
- All sessions use one MySQL account.
- Each captured client session opens one connection. ProxySQL may have used fewer, so raise `max_connections` on the target if needed.
- A deadlock or lock timeout that happens only on the new server is reported as a new error, even if it was chance. Run the replay again to confirm.
- The client is one Python process. The report warns when the client itself runs late. High traffic has not been measured.
- Only ProxySQL JSON logs are supported.

## Similar tools

- [sql-replay](https://github.com/Bowen-Tang/sql-replay) replays MySQL and TiDB slow logs and compares response times and errors. Use it when you have a slow log and no ProxySQL. It can also change the replay speed.
- [sqlreplayer](https://github.com/luijianfie/sqlreplayer) reads the general log, the slow log or CSV and replays the statements on several servers.

replaysql starts from ProxySQL logs, which keep prepared statement parameters. It also compares plans, row lock waits and result rows, and uses a second base server to measure noise. These notes come from the documentation of each project in December 2026, not from a benchmark.

## Development

```bash
uv run ruff check . && uv run mypy && uv run pytest
bash scripts/test-docker.sh
```

The Docker test starts six MySQL servers and one ProxySQL, and removes them at the end. Set `DISK=1` to keep the data on disk instead of in memory.

## License

MIT
