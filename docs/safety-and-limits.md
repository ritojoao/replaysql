# Safety and limits

## Safety

- Replay is read-only by default: writes are skipped and sessions are set to read only. `--allow-writes` turns this off.
- It refuses a target with the same address and port as a server in the capture. A slow log does not hold that address, so `replay` stops until you give it with `--source`. It also stops when that name does not resolve. This check cannot see through a tunnel, a proxy or another DNS name, so check the host yourself. If a server name in a ProxySQL log does not resolve on your machine, only the name is compared, and a note says so.
- It refuses MariaDB, TiDB and Vitess, which it finds by the version text of the server. This was tested with sample version texts, not with real servers.
- `EXPLAIN` can run a stored function that writes. `check` and `replay` undo this with `ROLLBACK`, which does not work for tables without transactions, such as MyISAM.
- A session that loses its connection stops. It does not continue on a new connection, because the rest of a transaction would run without its start.
- `CALL`, `KILL`, `SET GLOBAL`, `PREPARE ... FROM`, changes to accounts, roles, servers and resource groups, and other administrative statements never run. A statement that cannot be read with certainty, for example with an open quote, counts as a write.
- Give the replay user only the grants it needs. A read-only session does not stop `SET GLOBAL`, so this is your second protection.
- The password is read only from the environment.
- Reports and result files hold statements without their literal values. Table and column names stay. Only the owner can read the result file.

## Limits

- Unsigned integers in prepared statements, ProxySQL only: ProxySQL logs them as signed, so 200 can arrive as `-56`. The log does not say which one it was. If your negative values are really unsigned, use `--unsigned-ints`, which applies to all of them. The report counts these values.
- `FLOAT` and `DOUBLE` parameters, ProxySQL only: ProxySQL logs six decimals, so small digits can be lost. The report counts these too.
- A prepared execution with a parameter type that is not supported, for example `BIT` or `GEOMETRY`, or logged without its parameters, is not replayed, also when it is a write inside a transaction. `inspect` and the report count it. ProxySQL only.
- `LOAD DATA` and `LOAD XML` are never replayed, also with `--allow-writes`. They are counted as `skipped: administrative`. The rows that they loaded are missing on the target, so later reads and writes can differ from the capture.
- Row contents are compared only for `SELECT`, `WITH`, `TABLE` and `VALUES`, so not for writes, `SHOW` or `EXPLAIN`. They are also not compared when the statement uses a random or UUID function, a user or connection function, `VERSION()`, `SYSDATE()`, `SLEEP()`, `BENCHMARK()`, a lock function such as `GET_LOCK()`, `ROW_COUNT()`, `FOUND_ROWS()`, `LAST_INSERT_ID()`, a variable (`@`), a system schema, or `LIMIT` without `ORDER BY` at the same level. Row counts are still compared.
- Plans are read after the replay, with `EXPLAIN` on one new connection. The session variables, optimizer settings and temporary tables of the captured session are not in effect, and with `--allow-writes` the data already holds the replayed writes. A plan can differ from the one that ran. A statement on a temporary table counts as `EXPLAIN failed`.
- After Ctrl-C, `replay` stops the statements that are still running on the target with `KILL QUERY`. If the target does not answer, a statement can go on, hold its locks and, with `--allow-writes`, change data. Check `SHOW PROCESSLIST` before you restore the backup or start another replay.
- Transactions that were open when the capture began are replayed without their first statements.
- Order is kept inside each session. Between sessions only the timing is kept, so lock conflicts can differ from run to run.
- A slow server delays the later statements of the same session.
- All sessions use one MySQL account.
- The driver picks the collation of the connection from the version of the target. The report shows a difference, but does not remove it.
- Each session keeps fewer prepared statements open when `max_prepared_stmt_count` of the target is low. Preparing them again adds time.
- When a backslash allows two readings of a statement, the report hides what either reading hides. Some names can disappear, and different statements can then look the same.
- `SYSDATE()` ignores the captured time. A statement that reads `ROW_COUNT()`, `@@warning_count` or `@@error_count` gets no `SET` before it, because that would clear the value. It uses the last time set in its session, or the clock of the server, and its result is not compared when it depends on the time. A session that sets its own `timestamp` keeps it.
- A view, trigger or stored function can use `NOW()` without showing it in the statement. A read of this kind gets the last time set in its session, or the clock of the server.
- Each captured client session opens one connection. ProxySQL may have used fewer, so raise `max_connections` on the target if needed.
- A deadlock or lock timeout that happens only on the new server is reported as a new error, even if it was chance. If the server rolled the transaction back, the rest of that transaction is skipped and the replay is incomplete. Run the replay again to confirm.
- The client is one Python process. The report warns when the replay runs behind the captured pace and shows how much CPU the client used. In one run with 50 sessions of short reads, on a busy laptop with MySQL in Docker, it kept the pace at 500 statements per second and fell behind at 1,000 and above. Measure yours with a short window first.
- Slow query log: `PREPARE ... FROM` is skipped because the log drops its text. The statement run by `EXECUTE` is logged in full and is replayed.
- Slow query log: the format has no mark for the end of a statement, so a value can hold text that looks like another entry. When the end is not certain, the entries are skipped and counted. A statement with an open quote can take the entries after it with it.
- Slow query log: with `NO_BACKSLASH_ESCAPES`, a capture is read safely only when it shows a sign of that mode: its name, or a value that ends in a backslash. Without a sign, a crafted value that holds a slow log entry could still be replayed. Do not replay such a capture with `--allow-writes`. With a sign, many entries can be skipped.
- Slow query log: a connection reset is replayed as a `ROLLBACK`. Session variables and temporary tables are not cleared.
- Slow query log: a session without a default database is replayed with the last one written to the file, because the log does not show the difference.
- Slow query log: a restart of the server looks like `FLUSH SLOW LOGS`. A transaction that was open at a crash can be joined to a new session with the same thread id, and `--allow-writes` can then commit what the crash rolled back. A note counts the transactions that cross a server banner.
- Slow query log: the time of each statement is the logged end minus its duration.
- Slow query log: MySQL 5.7, MariaDB, Percona Server and managed services such as RDS have not been tested. Entries in another format are skipped and counted.
