# Changelog

## 0.1.0 (2026-12-22)

- `inspect`, `replay` and `compare` for ProxySQL JSON event logs.
- Read the MySQL slow query log of 8.0 and 8.4. `replay` needs `--source` for it, because the log does not name its server.
- Group statements that differ only in comments or in the number of inserted rows.
