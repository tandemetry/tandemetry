# ADR-017: The weekly Slack report is an opt-in one-shot command on a CronJob, sent at most once by us

- Status: Accepted
- Date: 2026-12-22

## Context
Teams should see the headline numbers without opening Grafana (#75). A Slack report is the first data
Tandemetry sends outside the operator's infrastructure, so hard rule 3 applies: only explicitly
configured exporters. An incoming webhook URL is itself the credential, and we found no idempotency
key in Slack's webhook documentation, so repeating a request whose answer was lost can post twice.
Reverts and rework are counted for 14 days after a merge, so for last week they are always empty.

## Decision
`tandemetry report slack` reads the Metrics API with its own API key, builds one message, posts it
once and exits. It has no database access. The message covers the last complete week (Monday to Sunday,
UTC) and, under its own dates, the reverts and rework of the week two weeks earlier, with the number of
merged pull requests already past their 14 days. It holds cohort and agent totals only: no people and
no repositories.

The command never repeats a post. Its exit code says whether a repeat is safe: 1 when nothing was
posted, 3 when the outcome is unknown (a 5xx answer, or a connection lost after it opened). The chart
runs it as a CronJob, off by default, whose `podFailurePolicy` retries only exit code 1. The webhook
must be `https`, except on the loopback address for local checks; redirects are not followed, and
errors never show the URL. The pod gets a NetworkPolicy of its own: DNS, `serve`, and
`networkPolicy.slack` on 443.

## Consequences
- + Without the two secrets and the switch nothing leaves the infrastructure.
- + A failure before the post is retried; an unknown outcome is left to a person, so a channel does not
  get the same report twice in the usual failures.
- − A report can be missed: a pod evicted or killed at any point is not retried. A pod that disappears
  without an exit code right after posting can still cause a repeat.
- − Outcomes are three weeks old when they arrive, and pull requests merged late are not in them yet.
- − An expired API key stops the report, and only the failed Job shows it.
- − NetworkPolicy cannot match host names, so by default the pod may reach any public IPv4 address on
  443, as `normalize` may for GitHub (ADR-014).
- − The API key crosses the pod network to `serve` over HTTP, fenced by NetworkPolicies (ADR-014).
- Rejected: reading ClickHouse directly — a second store user and a second path to the same numbers.
- Rejected: a scheduler inside `serve` — several replicas would each post, and the only pod exposed
  outside the cluster would hold the webhook URL.
- Rejected: retrying inside the command — it cannot know more than the exit code already says.
- Rejected: accepting only `hooks.slack.com` — GovSlack uses another host, and whoever can change the
  URL can already point it at a Slack workspace of their own.
