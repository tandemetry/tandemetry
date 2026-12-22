# Security policy

## Supported versions

Security fixes go into a new release; older releases are not patched. Upgrade to the newest one.

| Version | Supported |
| --- | --- |
| The newest release, including a pre-release (`rc`) | yes |
| Anything older | no |

## Report a vulnerability

Report it privately through GitHub:
**[Report a vulnerability](https://github.com/tandemetry/tandemetry/security/advisories/new)**.
Please do not open a public issue, pull request or discussion for it.

Include the version or image digest, how it is deployed (compose, Helm, host), the steps to reproduce
it and the impact you see. Use made-up data: never send webhook bodies, keys or events from a real
installation.

## What to expect

| Step | Target |
| --- | --- |
| First reply | 3 working days |
| Fix for a critical or high severity vulnerability | 30 days after it is confirmed |
| Fix for a lower severity | a following regular release |

These are targets of a project with one maintainer, not a contract. The fix is published with a GitHub
security advisory that credits you, unless you prefer otherwise. Please keep the details private until
then.

## Scope

In scope: the code, container image, Helm chart, compose file and workflows of this repository.
Out of scope: vulnerabilities in Kafka, ClickHouse, PostgreSQL, Grafana, Prometheus or Tempo
themselves (report them upstream), and risks already listed as
[accepted](docs/security.md#known-limits).

The threat model, SOC 2 mapping and data inventory are in [docs/security.md](docs/security.md). To
verify a published image, see [docs/releasing.md](docs/releasing.md).
