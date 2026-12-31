# Security Policy

## Reporting a vulnerability

Please report vulnerabilities privately by email to
[security@dragonflydb.io](mailto:security@dragonflydb.io).
Do not open a public issue or pull request for an undisclosed vulnerability.

Fixes are released in the latest version. We may backport them to older release lines, depending
on severity. Please check that the issue reproduces on the
[latest release](https://github.com/dragonflydb/dragonfly/releases/latest) before you report it.

## Security model

Dragonfly is designed to run in a trusted network and to be accessed by trusted clients.

| Deployment | Status |
|---|---|
| Trusted network | Recommended |
| Public access with both TLS and authentication enabled | Supported, but not recommended |
| Public access without TLS or without authentication | Not supported |

If you do allow public access:

- Enable `--tls` and require authentication for every user, including `default`.
- Limit the source addresses with a firewall where you can.
- Disable the HTTP console on the main port with `--primary_port_http_enabled=false`.
- Do not expose the admin port or the Memcached port.

Keep in mind:

- **Authentication is off by default.** Without a password or ACL rules, every client that can
  connect has full control of the instance: it can read and delete all data, change the
  configuration and run `SHUTDOWN`. This is documented behavior, not a vulnerability.
- **To restrict access**, set `--requirepass` or configure ACL users, limit the listening address
  with `--bind`, and use TLS and network rules where needed.
- **When started by systemd** with neither a password nor `--bind`, Dragonfly listens for clients
  on localhost only. This does not apply to containers, to manually started binaries or to the
  admin port.
- **The Memcached port** (`--memcached_port`, off by default) has no authentication, even when
  `--requirepass` is set. The Unix socket (`--unixsocket`) skips authentication and ACL checks.
  Restrict access to both.

## What we consider a vulnerability

- Bypassing authentication, or crashing or reading data from a password-protected instance before
  authenticating.
- An ACL user running commands, or accessing keys, channels or databases, that their rules deny.
- Memory corruption, or disclosure of server memory, triggered by client input. This holds even
  without a password: access to Dragonfly must not give control over the host it runs on.
- A crash that an authenticated user can trigger without administrative permissions.

## What we do not consider a vulnerability

Please open a regular [issue](https://github.com/dragonflydb/dragonfly/issues) for these:

- The lack of authentication in the default configuration, or the consequences of public access
  without TLS or without authentication.
- Documented effects of a command on a client that is allowed to run it, such as `FLUSHALL`,
  `SHUTDOWN` or `DEBUG`.
- High memory or CPU usage from expensive but valid commands or scripts, or from large values.
- Issues that require control of the host, the configuration, or the files Dragonfly loads at
  startup.
- Reports from scanners or AI tools without a reproduction that you have verified yourself.

## Severity

We score reports with CVSS 3.1 against an instance that has authentication configured, because an
instance without it already gives every client full control. We may change the severity suggested
in a report before we publish it.

- Use `PR:N` only if the issue can be triggered **before** authentication on such an instance.
- Use `PR:L` if it needs an authenticated user without administrative permissions.
- Use `PR:H` if it needs administrative commands, such as `REPLICAOF`, `CONFIG`, `DEBUG` or `ACL`.

Typical scores for common reports:

| Issue | Vector | Score |
|---|---|---|
| Crash before authentication | `AV:N/AC:L/PR:N/UI:N/S:U/C:N/I:N/A:H` | 7.5 High |
| Crash by an authenticated user | `AV:N/AC:L/PR:L/UI:N/S:U/C:N/I:N/A:H` | 6.5 Medium |
| Crash that needs administrative commands | `AV:N/AC:L/PR:H/UI:N/S:U/C:N/I:N/A:H` | 4.9 Medium |

## What to include in a report

- The Dragonfly version, the flags it was started with, and any ACL rules.
- The exact commands or a script that reproduces the issue, and the resulting output or stack
  trace.
- The minimum permissions needed to trigger it.
- A CVSS 3.1 vector that follows the rules above.

Please send one report per root cause, and check the
[published advisories](https://github.com/dragonflydb/dragonfly/security/advisories) first.
