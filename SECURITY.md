# Security policy

## Supported versions

NEXUS is pre-release (alpha). Security fixes are applied to `main` only.

## Reporting a vulnerability

Please **do not** open a public issue for security problems. Report them
privately through GitHub's
[private vulnerability reporting](https://github.com/dcr6174/nexus-harness/security/advisories/new)
("Security" tab -> "Report a vulnerability"). Include:

- a description of the issue and its impact,
- steps to reproduce or a proof of concept,
- affected commit or version.

You should receive an acknowledgement within 7 days. Please allow a
reasonable disclosure window (normally up to 90 days) for a fix before
publishing details.

## Security properties the project aims for

- Credentials are read from environment variables, never from config files
  (unknown config keys are rejected) and never logged. Tests check that
  gateway and provider keys do not appear in captured logs.
- Gateway API keys (`NEXUS_API_KEYS`) are compared in constant time.
- Request bodies, message counts and input sizes are bounded. Event channels
  and SSE parsing buffers are bounded.
- Model output and retrieved content are treated as untrusted. NEXUS does
  not execute tools in v0.1.

## Out of scope for v0.1

TLS termination (run behind a reverse proxy), per-key quotas, multi-tenant
isolation and sandboxed tool execution are on the roadmap and not
implemented yet. Do not expose the gateway to untrusted networks without a
TLS-terminating proxy and `NEXUS_API_KEYS` set.
