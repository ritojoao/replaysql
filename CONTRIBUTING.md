# Contributing

Bug reports, results from a real upgrade, docs fixes and pull requests are welcome. Results from a server or version that is not in the README table help most.

## Never send a real capture

A capture and its values are a copy of your data. Write a small example with made-up values instead. Report security problems as [SECURITY.md](SECURITY.md) says, not in an issue.

## Rules that every change must keep

- Replay is read-only unless the user gives `--allow-writes`.
- A statement or log entry that cannot be read with certainty is skipped and counted, never guessed.
- `compare` never reports a pass when the test is incomplete.
- Reports hold no literal values.

## Development

You need Python 3.10 or later and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --locked
uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest -q
```

The integration tests need Docker. CI runs all three:

```bash
bash scripts/test-docker.sh
bash scripts/test-slowlog.sh
bash scripts/test-fleet.sh
```

## Pull requests

1. Open an issue first for anything bigger than a small fix.
2. Add or update a test that fails without your change.
3. Add a line under `Unreleased` in [CHANGELOG.md](CHANGELOG.md).
