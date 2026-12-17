# Security Policy

## Supported Versions

Only the latest published release is supported. Fixes are not back-ported to earlier major or minor
versions; upgrade to the current release to pick them up.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, use [GitHub Security Advisories](https://github.com/sendline-now/clickhouse4s/security/advisories/new)
to report privately, or email **shadowsmind.dev@gmail.com** with details and, if possible, a minimal
reproduction.

You should expect an acknowledgement within a few days. Once a fix is available, we'll coordinate on
disclosure timing and credit before making anything public.

Include the affected module, the ClickHouse and JDK versions, the transport and the runtime. Remove passwords, tokens,
HTTP request targets, SQL parameters and private certificates from logs and captures.
