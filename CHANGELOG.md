# Changelog

## 0.4.0 (2026-12-24)

The format of the result files did not change. Files written by 0.3 can be compared with this version.

Changed:

- MariaDB targets are refused, like TiDB and Vitess. They were never tested.
- `compare` exits with 2 when only one side replayed writes, or when a statement never worked on the base. The second case is listed as `FAILED ON BASE ONLY`. Both could exit with 0.
- `compare` rejects `--ratio`, `--min-ms` and `--min-count` values that make no sense, such as `nan`, which could hide new errors.

Security:

- Reports and result files could show part of a value from a statement written under `NO_BACKSLASH_ESCAPES`.

Added:

- `--source` can be repeated, once for each source server, and accepts `[address]:port`.
- SIGTERM and SIGHUP keep what was measured, like Ctrl-C. All three stop the statements that still run on the target.
- `replay` counts the new errors, and says why a replay is incomplete.
- `check` prints what the capture lost, fails with `--allow-writes` on a target with `innodb_read_only`, and counts the statements that it cannot check.
- `--statement-timeout` also limits the `EXPLAIN` statements of `check` and `replay`.
- The report shows the schema of each statement. The settings that differ include the session collation, the query cache, and the redo log and isolation names of older servers.
- `compare --json` has `failed_on_base`, `never_worked_on_base` and `timed_executions`.

Fixed:

- When only the target rolled back a transaction, for example after a deadlock, the rest of it ran in autocommit. It is now skipped and counted, and the replay is incomplete.
- An unexpected error exits with 2. It exited with 1, which means a regression.
- The result file is replaced only when the new one is complete. If it cannot be saved, a private copy goes to the temporary directory.
- A missing password, a bad `--source`, an unreadable `--ssl-ca` and an unwritable `-o` are reported before the capture is read.
- Prepared statements no longer fail with error 1461 when `max_prepared_stmt_count` is low.
- `--from` and `--to`: a DDL that fails after its implicit commit ends the transaction, and `SET GLOBAL autocommit` no longer changes the session.
- `check`: a missing table is a warning only when the replay creates it, also with `CREATE OR REPLACE` and `RENAME`.
- `compare`: ProxySQL digests with the same shape are one finding, so each `id` is unique.
- `compare`: a different row count of `WITH ... UPDATE` and `WITH ... DELETE` is reported.
- Slow query log: after a `use` line that cannot be read, statements are skipped. They ran in the previous schema.
- Slow query log: a log with no readable entry says so.
- ProxySQL: an entry with a missing or wrong field is counted. It ended in a traceback.
- ProxySQL: `SET timestamp = 0` goes back to the real clock, like `DEFAULT`.

## 0.3.0 (2026-12-23)

Result files have a new format. Files written by 0.2 are refused, so run `replay` again on both servers.

Added:

- `replaysql check` tests a target before a replay: version, TLS, read-only state, free connections, privileges, and `EXPLAIN` on one sample of each statement.
- `--from` and `--to` replay a part of the capture. Transactions are kept or dropped whole, and earlier `SET` statements are sent first.
- `--statement-timeout` stops a statement that runs too long and counts it as the error `timeout`.
- `--ssl-ca` requires TLS and verifies the certificate and the host name.
- `compare --json` prints the report as JSON, with a stable `id` for each finding.
- `inspect` shows the time range of the capture and the most sessions open at once.

Fixed:

- With `--allow-writes`, the `EXPLAIN` of a statement whose subquery calls a stored function that writes could change data on the target. It is now rolled back.

## 0.2.0 (2026-12-22)

Result files have a new format. Files written by 0.1 are refused, so run `replay` again on both servers.

Security:

- A statement text that holds a copy of a slow log entry could be read as a separate statement and replayed. An entry is now skipped and counted when its end is not certain.
- A session that lost its connection continued on a new one, so the rest of a transaction ran in autocommit. The session now stops and the replay is incomplete.
- Refuse TiDB and Vitess as the target.
- The result file is readable only by its owner.

Fixed:

- Prepared statements that returned a negative `TIME` or a zero date could look equal when they were not.
- `ORDER BY` inside parentheses no longer counts as the order of the whole result, and a `LIMIT` needs an `ORDER BY` at its own level to be compared.
- ProxySQL events with a digest of only zeros were put in one group.
- Ctrl-C keeps what was measured, and the replay is incomplete.
- `compare` exits with 2 when a statement never worked on either side. It exited with 0.
- `compare` refuses a `--repeat` that is a copy of another result, or that differs from the base in version or in `--allow-writes`.
- An empty capture, a pipe, a damaged gzip file and an unknown format are errors with a clear message.

Added:

- Read any gzip file, whatever its name.
- `NOW()` and column defaults such as `CURRENT_TIMESTAMP` get the captured time in every replay, so these results can be compared. `--server-clock` turns this off.
- The report orders statements by the total time they added and shows the total on both sides.
- The report lists server settings that differ.

## 0.1.1 (2026-12-22)

Security:

- Version 0.1.0 could run `SET GLOBAL` and similar statements in a read-only replay when a comment in the statement held a quote and the replay user had the privilege. Comments, hints, quoted names and strings are now read in one pass, and executable comments are checked as code.
- Never run role, server, resource group, group replication, `ALTER INSTANCE`, `BINLOG` and `PREPARE ... FROM` statements, nor `CREATE FUNCTION ... SONAME`.
- Reports no longer show a value from a statement with an open quote or comment, nor binary literals such as `0b101`.
- Refuse the captured server also when `--only-user` hides its events, when its port has leading zeros or when its name differs in case.

Fixed:

- A prepared statement used in 2 schemas always ran in the first one.
- An error sent after the first row of a prepared statement made the replay wait forever.
- A connection lost after the replay discarded all measurements.
- `replay` checks that it can write the output file before it sends anything.
- `compare` exits with 2 when nothing succeeded on the base. It exited with 0.
- Statements that fail on both sides are listed.
- One error in `--repeat` no longer hides many equal errors on the new server.
- The p95 of 20 executions was the maximum.
- `SELECT REPLACE(...)` and `SELECT INSERT(...)` are reads.
- One malformed `DECIMAL` no longer stops the load, and text with U+FFFD is counted.

Added:

- The report shows how far the replay ran behind the captured pace and how much CPU the client used.

## 0.1.0 (2026-12-22)

- `inspect`, `replay` and `compare` for ProxySQL JSON event logs.
- Read the MySQL slow query log of 8.0 and 8.4. `replay` needs `--source` for it, because the log does not name its server.
- Group statements that differ only in comments or in the number of inserted rows.
