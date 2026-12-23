# Changelog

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
