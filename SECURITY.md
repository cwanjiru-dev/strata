# Security policy

## Supported versions

Only the latest release of Strata receives security fixes. Fixes are not backported to older releases while the project is before 1.0.

## Reporting a vulnerability

Please **do not** open a public issue for a security problem.

Report it privately through GitHub's private vulnerability reporting instead: open the repository's **Security** tab and choose **Report a vulnerability**. Please include:

- the affected version or commit;
- a description of the problem and its impact;
- the smallest input or sequence of steps that reproduces it.

You can expect an acknowledgement within 5 working days and a fix or mitigation plan within 30 days. Once a fix is released, the advisory is published with credit to the reporter, unless you prefer not to be named.

## Scope

Particularly welcome are reports about the WAL or snapshot format, crash recovery or the wire protocol, about any way to corrupt persisted state, and about any input that causes a crash, a hang or unbounded memory use.
