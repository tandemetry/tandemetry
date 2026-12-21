# ADR-015: Supply chain: pinned inputs, Dependabot, scanning gates, signed images

- Status: Accepted
- Date: 2026-12-20

## Context
Tandemetry runs inside a customer's infrastructure with read access to metadata about their code
(hard rule 3), so whatever we build and ship must be traceable to reviewed inputs. Today every
GitHub Action and base image is referenced by a tag, and tags are mutable: in March 2025 the tags
of `tj-actions/changed-files` were moved to a commit that dumped CI secrets into public logs. No
dependency or image is scanned for known vulnerabilities, no image is published, and nothing a user
runs can be verified against the workflow that built it. SOC 2 asks for controlled changes (CC8.1)
and for known vulnerabilities to be found and fixed (CC7.1). The project has one maintainer, so
the controls must run without manual upkeep beyond reviewing pull requests.

## Decision
Pin every build input to an immutable reference and let a bot propose the updates. Every `uses:` in
a workflow names a full commit SHA with its version in a comment, every checkout drops its token
(`persist-credentials: false`), and every workflow starts from read-only or empty `permissions` and
grants a write scope only to the job that needs it. Every image a Dockerfile pulls is `tag@sha256:`
(a helper image such as `uv` gets its own `FROM … AS` stage so that the updater sees it), and the
BuildKit frontend is the one built into the engine, not a `# syntax=` image pulled at build time.
The uv version is `required-version` in `pyproject.toml`, which local runs and `setup-uv` in CI
both obey and which equals the uv image's tag; pre-commit hooks are frozen to commit SHAs.
Container tools that CI runs with `docker run` are pinned by digest too and bumped by hand, as
gitleaks is pinned by checksum. Dependabot proposes weekly, grouped minor and patch updates for
`uv`, `github-actions`, `docker` and `pre-commit`, with a seven-day cooldown so a release younger
than a week, the usual window in which a malicious release is pulled, is never proposed; security
updates are not delayed. A new Python minor version for the image is never proposed: moving to it
is a deliberate change of `requires-python`, CI and the image together. The compose and k3d store
images are a tested development recipe pinned to exact versions, not shipped, so they stay out of
this policy. CI then gates every change: `pip-audit` on the hashed export of `uv.lock`,
Trivy on the built image (fail on HIGH or CRITICAL with a fix available), CodeQL for Python and
for the workflows themselves, and OpenSSF Scorecard on `main`. A finding that cannot be fixed yet
goes into `.trivyignore` with an `exp:` date at most 90 days ahead and a comment naming the reason
and the tracking issue; Trivy stops honouring it after that date. A release publishes a multi-arch
image to `ghcr.io/tandemetry/tandemetry:<version>` (no `latest`, no build cache), scanned before
the push, signed keyless with cosign through the workflow's OIDC identity, and carrying a GitHub
build provenance attestation (SLSA) and a CycloneDX SBOM attestation. The chart references the
image by tag by default and by digest when `image.digest` is set.

## Consequences
- + A moved tag or a hijacked action cannot change what CI runs or what a release contains; a
  change to any input is a reviewed pull request.
- + Users verify an image with `cosign verify` or `gh attestation verify` against the release
  workflow's identity, and admission controllers can enforce it.
- + Known vulnerable dependencies and base-image packages block the change that brings them in.
- − A new HIGH CVE with a fix in the base image can block an unrelated pull request or a release;
  the remedy is the Dependabot digest bump or a dated `.trivyignore` entry, never an open-ended one.
- − SHA pins are unreadable on their own; the version comment and Dependabot keep them legible and
  current. Digest-pinned `docker run` tools need a manual bump.
- − The publish and signing path runs for real only on a release, and PyPI cannot be undone; the
  first one is a pre-release (`rc`), and the image build and scan run on every pull request.
- Rejected: Renovate — a third-party app with write access to the repository, or a self-hosted
  runner and token to maintain.
- Rejected: BuildKit SBOM and provenance attestations — unsigned, and a second source of truth next
  to the signed GitHub attestations.
- Rejected: a `latest` tag — a mutable reference works against pinning by digest.
- Rejected: CodeQL default setup — not versioned in the repository, and it cannot coexist with the
  workflow.
