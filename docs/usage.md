# Usage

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

Without `mysql-eventslog_stmt_parameters=1`, every prepared statement with placeholders is dropped.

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

Run `FLUSH SLOW LOGS` after you set the new file name, so that the capture starts with the banner of the server. A file without a banner goes on in the schema of the file before it, so give all files of one capture together.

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

Repeat `--source` once for each source server, for example for a primary and its replicas.

These options are also useful:

- `--only-user app` keeps only the statements of one captured user. Use it to drop `root` or monitoring sessions, for example from a slow log. `inspect` and `check` take it too.
- `--port` is the port of the target. The default is 3306.
- `--label` is the name of the server in the report. The default is `host:port`.
- `--unsigned-ints` reads negative integer parameters as unsigned values. See [safety and limits](safety-and-limits.md#limits).

Use `--allow-writes` on every replay or on none. `compare` exits with 2 when only one side replayed writes.

`--repeat` takes a second replay on a server equal to the base, with the same version and the same `--allow-writes`. It is used as the noise level: latency must be worse than both, and a result or row count that already differs between those two is not reported. An error seen in the repeat is reported only when it is 2 times as frequent on the new server (`--ratio`). Use it: without it, small differences such as the time of a `COMMIT` can look like regressions. It lowers the noise but does not remove it. On a busy machine, equal servers can still look 2 times slower on short statements, in the median too. Run nothing else on the machine, and replay again before you trust a result with no plan change.

Replayed writes change the data. Restore the backup before you replay again on the same server.

Before each write, and before each read that uses `NOW()`, `CURDATE()` or a similar function, `replay` runs `SET TIMESTAMP` with the captured time. Every server then stores and returns the same time, and a filter such as `created_at > NOW() - INTERVAL 1 DAY` finds the rows it found in the capture. This is never part of the measured time, but it is one more round trip, so it can add delay to a session that is already behind the captured pace. Use `--server-clock` on every replay to turn it off.

A statement is slower when its median, or its p95 with 20 executions or more, grows by 2 times and by 1 ms. It needs 5 executions that worked on both sides. With fewer, a slow statement is listed as `MAYBE SLOWER` and does not change the exit code. Change this with `--ratio`, `--min-ms` and `--min-count`.

`compare` exits with 0 when there is no regression, 1 when there is one and 2 on error. It also exits with 2 when a replay is incomplete, for example because the target ran out of connections, a connection was lost, you pressed Ctrl-C, or only the target rolled back a transaction and the rest of it was skipped. `replay` does the same. SIGTERM and SIGHUP act like Ctrl-C: what was measured is saved. `compare` also exits with 2 when every read and write failed on the base, because then nothing was tested. A statement that fails on both sides, with no error in the capture, is listed as `FAILED ON BOTH SIDES`. When none of its executions worked and there is no regression, `compare` exits with 2, because that statement was not tested. It does the same for a statement that never worked on the base, listed as `FAILED ON BASE ONLY`. A changed plan alone is reported but is not a regression. A different row count, listed as `DIFFERENT ROW COUNT` for writes and for reads whose rows are not compared, is reported but does not change the exit code. In JSON it is `different_row_counts`.

In each group of the report, the statement that added the most total time comes first. The total counts only the executions that worked on both sides. The report also lists the server settings that differ between the two servers, from a fixed list of settings that can change results, plans or latency, and shows when the repeat server is not configured like the base.

Different results count as a regression only when both replays were read-only. When writes are replayed, a read can run just before or just after a write of another session, so the difference is reported but does not change the exit code.

### Check a target first

`check` takes the options of `replay`, except `-o`, `--label` and `--server-clock`. It does not run the capture. It exits with 2 when the target is not ready.

```bash
replaysql check events.* --host new --user replay --allow-writes
```

It reports the server version, TLS, a read-only server, the connections that the capture needs against those that are free, and privileges that the replay user should not have. It also runs `EXPLAIN` on one sample of each statement, so a missing table or grant appears before the replay. A table or schema that is missing is only a warning when the replay itself creates it. Statements without `EXPLAIN`, such as `ALTER TABLE`, `TRUNCATE` and `SHOW`, are counted but not checked. A statement that passes here can still fail in the replay.

`check` also prints what the capture lost, for example the events outside `--from` and `--to`, and fails when you use `--allow-writes` on a target with `innodb_read_only`, such as an Aurora reader.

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

`--statement-timeout 30` stops each statement that runs for more than 30 seconds, reads and writes, and counts it as the error `timeout`. Without it, one bad plan can hold a session for hours. It uses one more connection, which sends `KILL QUERY`. `compare` refuses results with different limits. The `EXPLAIN` statements of `check` and `replay` have the same limit.

### Verified TLS

Without `--ssl-ca`, the connection uses TLS when the server offers it, but the server is not verified. `--ssl-ca ca.pem` requires TLS and a valid certificate for the name in `--host`. The certificate authorities of the system are trusted too.

The certificates that MySQL makes by itself do not pass this check.

### Use in CI

`compare --json` prints the report as JSON, with the same exit code: 0 for no regression, 1 for a regression and 2 for an incomplete replay. `findings` holds everything in the report, so use the exit code or `verdict`, and filter on `regression`. Each finding has an `id` that stays the same between runs. `schema_version` changes when a field is removed or changes its meaning. `median_ms`, `p95_ms` and `total_ms` mean nothing when `timed_executions` is 0. The JSON holds table and column names, but not literal values.
