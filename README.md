# replaysql

**Find out what a MySQL upgrade breaks before your users do.**

[![CI](https://github.com/ritojoao/replaysql/actions/workflows/ci.yml/badge.svg)](https://github.com/ritojoao/replaysql/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/replaysql)](https://pypi.org/project/replaysql/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/ritojoao/replaysql/blob/main/LICENSE)

replaysql takes traffic captured from a MySQL server, replays it on the old and on the new version, and reports what changed: latency, plans, row locks, errors and results. It reads ProxySQL JSON logs and the MySQL slow query log. MySQL only today.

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

## See it work

You need Docker and [uv](https://docs.astral.sh/uv/). This starts three throwaway MySQL servers, captures traffic on one, replays it on 8.0.41 and on 8.4.5, prints the report and removes the servers:

```bash
git clone https://github.com/ritojoao/replaysql.git
cd replaysql
demo/run.sh
```

## How it works

1. ProxySQL or the MySQL slow query log records the traffic, with the values of prepared statements.
2. You restore the same backup on two or three servers, away from production.
3. `replay` sends the traffic to each server. Each captured session gets its own connection and keeps its order and pace.
4. `compare` matches the same executions on both sides and writes a Markdown or JSON report.

## Quickstart

It needs Python 3.10 or later.

```bash
pip install replaysql
```

Capture first: [ProxySQL](https://github.com/ritojoao/replaysql/blob/main/docs/usage.md#proxysql) or the [slow query log](https://github.com/ritojoao/replaysql/blob/main/docs/usage.md#slow-query-log). **Both logs hold real values from your queries.** Treat them like a copy of the database.

Then replay on restored copies, never on production:

```bash
export REPLAYSQL_PASSWORD=...
replaysql inspect events.*
replaysql replay events.* --host old-1 --user replay --allow-writes -o old-1.json
replaysql replay events.* --host old-2 --user replay --allow-writes -o old-2.json
replaysql replay events.* --host new --user replay --allow-writes -o new.json
replaysql compare old-1.json new.json --repeat old-2.json > report.md
```

`old-2` is a second server equal to `old-1`. It shows how much two equal servers differ, so that noise is not reported as a regression. `compare` exits with 0 when there is no regression, 1 when there is one and 2 when the test is incomplete, so it can run in CI.

A slow log also needs `--source`, the address of the server it came from. All options are in [docs/usage.md](https://github.com/ritojoao/replaysql/blob/main/docs/usage.md).

## Safety

- Replay is read-only by default. `--allow-writes` turns this off.
- It refuses a target with the same address and port as a server in the capture.
- `SET GLOBAL`, `KILL`, `CALL` and account changes never run.
- Reports hold statements without their literal values.

Read [docs/safety-and-limits.md](https://github.com/ritojoao/replaysql/blob/main/docs/safety-and-limits.md) before you replay. It has the full list and the cases that these checks do not cover.

## Tested versions

| Component | Versions |
|---|---|
| Target server | MySQL 8.0.41, 8.4.5 and 8.4.13 |
| ProxySQL log | ProxySQL 3.0.14 |
| Slow query log | MySQL 8.0.41 and 8.4.13 |
| Python | 3.10, 3.13 and 3.14 |
| MySQL Connector/Python | 9.0.0 and 26.10.0 |

All in Docker or on a laptop, with synthetic traffic.

Status: alpha. It has not been used in production yet. If you try it on a real upgrade, [tell us what happened](https://github.com/ritojoao/replaysql/issues/new/choose).

## Similar tools

- [sql-replay](https://github.com/Bowen-Tang/sql-replay) replays MySQL and TiDB slow logs and compares response times and errors. It can also change the replay speed, which replaysql cannot.
- [sqlreplayer](https://github.com/luijianfie/sqlreplayer) reads the general log, the slow log or CSV and replays the statements on several servers.

replaysql also reads ProxySQL logs, which keep prepared statement parameters. It compares plans, row lock waits and result rows, and uses a second base server to measure noise. These notes come from the documentation of each project in December 2026, not from a benchmark.

## Development

```bash
uv sync --locked
uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest -q
bash scripts/test-docker.sh
bash scripts/test-slowlog.sh
bash scripts/test-fleet.sh
```

The first Docker test starts six MySQL servers and one ProxySQL. The second captures with the slow log and starts five MySQL servers. The third tests TLS, `check`, `--statement-timeout` and the time window on three MySQL servers. All remove them at the end. In the first, set `DISK=1` to keep the data on disk instead of in memory.

See [CONTRIBUTING.md](https://github.com/ritojoao/replaysql/blob/main/CONTRIBUTING.md) before you open a pull request.

Related: [mysql_partman](https://github.com/ritojoao/mysql_partman) manages MySQL partitions in pure SQL, and [mysql-ops-mcp](https://github.com/ritojoao/mysql-ops-mcp) is a read-only MCP server for MySQL operations.

## License

MIT
