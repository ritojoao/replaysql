# Security policy

## Supported versions

Only the latest release gets fixes.

## Report a problem

Open an issue that asks for a private contact, without the details of the problem. Do not attach a capture, a slow log or a result file. They can hold data of your users.

## What counts as a security problem

- A replay without `--allow-writes` changes data or server settings.
- A statement from the capture runs although [docs/safety-and-limits.md](docs/safety-and-limits.md) says that it never runs.
- A value from the capture appears in a report, a result file or an error message.
- The replay runs on a server that the capture came from, although `--source` or the log names it.
- `--ssl-ca` accepts a server with a certificate that is not valid for its name.

The limits listed in [docs/safety-and-limits.md](docs/safety-and-limits.md) are known. Tell us if one of them is worse than described.
