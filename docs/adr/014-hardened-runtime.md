# ADR-014: Hardened runtime: restricted pods, a database user per role, encrypted transport, default-deny network

- Status: Accepted
- Date: 2026-12-19

## Context
The Helm chart (ADR-013) reads every secret by reference and mounts no API token. Still, its pods
may run as any user with a writable root filesystem, every workload shares one ClickHouse and one
PostgreSQL user, client connections to Kafka, ClickHouse and PostgreSQL are plaintext and
unauthenticated, and any pod in the cluster can reach any Tandemetry pod. Tandemetry stores
metadata about a customer's code (hard rule 3), so a compromised pod must not be able to escalate,
write where it should not, read or change data outside its role, or open connections the pipeline
never needs. The upstream Kafka, ClickHouse and PostgreSQL images start as root, and production
runs those stores outside the chart (ADR-013).

## Decision
Every Tandemetry pod meets the Pod Security Standard `restricted`: it runs as the image's numeric
non-root user with the `RuntimeDefault` seccomp profile, no privilege escalation, no Linux
capabilities and a read-only root filesystem, with a size-limited `emptyDir` at `/tmp`. The
operator labels the release namespace `pod-security.kubernetes.io/enforce=restricted`; the chart
does not own the namespace it installs into. The k3d recipe runs the data stores in their own
namespace, `tandemetry-data`, at `baseline`. This also matches production, where the stores run
outside the release namespace (ADR-013). Compose runs the application containers read-only, without capabilities and with
`no-new-privileges`. Each workload connects to each store as its own user, never an admin, with
only the grants it uses: in ClickHouse `tandemetry_migrate` creates and drops tables and views,
`tandemetry_consume` only inserts into `events`, `tandemetry_attribute` reads and inserts only into
`events` (it stores what it attributes, as `consume` does) and `pull_request_attributions`, and `tandemetry_serve` reads under a read-only profile with capped
time, memory and rows; in PostgreSQL `tandemetry_migrate` owns the database and its tables and
`tandemetry_serve` reads and writes rows of `public` through default privileges, while the
migration revision lives in a `migrations` schema only the migrator can use. The platform creates these
users; the chart names them and their Secrets. Compose and the k3d recipe create them from one
ClickHouse users file and one idempotent PostgreSQL script, which also moves an existing database
to the new owner. The chart is secure by default on the wire: Kafka over `SASL_SSL`
with SCRAM-SHA-512, ClickHouse over HTTPS with certificate verification and PostgreSQL with
`verify-full`, each verified through an SSL context built from a CA in a Secret or, without one,
the image's system CA bundle; a value explicitly disables each one, which the k3d values do for
their dev stores. TLS from
outside ends at the cluster edge: a Gateway API `HTTPRoute`, or an `Ingress` on clusters without
Gateway API, exposes only the webhook and API paths of `serve` with the platform's certificate.
NetworkPolicies select only the release's pods: a default deny for ingress and egress, then one
allow per flow the pipeline uses (DNS; the edge to `serve`; Kafka, ClickHouse and PostgreSQL per
workload; GitHub on 443 for `normalize` only; the metrics port to the named scrapers; OTLP when
set). The chart cannot know where the stores or scrapers are, so it refuses to render with
policies on and a required peer missing. The policies for the hook Jobs are hooks themselves,
created before the Jobs, so the Jobs are fenced from the first install.

## Consequences
- + A pod that is taken over cannot gain privileges, write outside `/tmp`, or reach anything but
  its own flows; `serve`, the only pod exposed outside the cluster, can only read ClickHouse, and
  `consume` cannot even read the events it writes.
- − The ClickHouse migrator holds `DROP TABLE`: `CREATE OR REPLACE VIEW` swaps through a temporary
  table. It is the schema owner, the only user that needs it.
- + Default installs encrypt and authenticate every connection; an insecure transport is an
  explicit, visible value, not an omission.
- + Each control is a test over the rendered chart, so a regression fails CI.
- − Installing needs more from the platform: the namespace label, the role users, the CAs or
  public certificates, and peers for every flow. The README gives the exact SQL, Secret names and
  values, and the chart's failure messages name the missing value.
- − Standard NetworkPolicy cannot match DNS names, so GitHub egress is an IP block (by default
  the internet without private ranges, on 443, for `normalize` only).
- − Hook NetworkPolicies are not removed by `helm uninstall`. They only allow traffic for pods
  that no longer exist; the README gives the one-line cleanup.
- − The probes of a default-deny pod rely on the CNI allowing kubelet traffic from the node, as
  k3s and the common CNIs do; the README lists it as a pitfall.
- − The k3d recipe keeps Kafka and ClickHouse on plaintext and PostgreSQL on `require` with a
  self-signed certificate, to stay a laptop demo; TLS and SCRAM on the client side are proven by
  integration tests against real servers.
- Rejected: hardening the upstream data-store images to `restricted` in the recipe — fragile
  ownership workarounds for images production does not run in the chart.
- Rejected: TLS inside the `serve` pod — a second certificate path and reloads; the edge already
  holds the certificate and NetworkPolicy fences the hop behind it.
- Rejected: a service mesh with mTLS between pods — a new technology outside the accepted stack.
- Rejected: plaintext transport by default with an opt-in for TLS — secure settings would depend
  on the operator remembering them.
- Rejected: FQDN egress policies (Cilium, Calico) — tied to one CNI.
- Rejected: Kafka ACLs per topic and group in the chart — authorization stays on the broker's
  side; the README recommends it.
