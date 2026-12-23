# Security policy

## Supported versions

Security fixes apply to the latest version only.

## Report a vulnerability

Don't open a public issue for a security vulnerability. Instead,
[report it privately on GitHub][report]. In the report, include the following
information:

*   The version that you use.
*   The steps to reproduce the problem.
*   What an attacker can do.

A client must not be able to crash the broker, or to read or write files outside the
data directory. Report any way to do so.

The broker has no authentication and no encryption, and doesn't limit the memory, the
disk space, and the files that clients make it use, as described in the
[README](README.md#limitations). Reports about the lack of these features aren't
treated as vulnerabilities.

[report]: https://github.com/thirathawat/event-broker/security/advisories/new
