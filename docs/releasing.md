# Releasing

A GitHub Release runs `.github/workflows/release.yml`, which publishes a signed container image to
`ghcr.io/tandemetry/tandemetry` and then the Python package to PyPI
([ADR-015](adr/015-supply-chain.md)). No registry, signing or PyPI credentials are stored in the
repository: the workflow proves its identity with short-lived GitHub tokens
([trusted publishing](https://docs.pypi.org/trusted-publishers/) for PyPI,
[keyless signing](https://docs.sigstore.dev/cosign/signing/overview/) for the image).
PyPI only accepts it from this repository, the workflow `release.yml` and the GitHub environment
`pypi`; all three names must match the publisher configured on PyPI.

## Procedure

1. Set the new version in `pyproject.toml` and as `appVersion` in
   `deploy/helm/tandemetry/Chart.yaml`, run `uv lock`, merge the change through a PR.
2. Create a GitHub Release on `main` with the tag `v<version>` (for example `v0.1.0rc1`). Mark an
   `rc` as a pre-release.
3. Wait for the `sign` job. After the first release only, make the package public: the
   organization's **Packages → tandemetry → Package settings → Change visibility**. Then
   [verify the image](#verify-the-image).
4. Approve the deployment to the `pypi` environment.
5. Verify: `pip install tandemetry==<version> && tandemetry --version`.

The workflow fails before publishing if the tag differs from the version in `pyproject.toml`, or if
Trivy finds a HIGH or CRITICAL vulnerability that has a fix. PyPI comes last because a version
published there can never be replaced: fix forward with a new version, and never release the same
version twice.

If a job fails, use **Re-run failed jobs**. Until `sign` succeeds the version tag may exist
unsigned. Never use **Re-run all jobs** once `sign` has succeeded: it rebuilds the image and moves
the released tag to a new digest.

## What a release publishes

| Reference | Content |
| --- | --- |
| `ghcr.io/tandemetry/tandemetry:<version>` | multi-arch image: cosign signature, SLSA build provenance |
| `…:<version>-amd64`, `…:<version>-arm64` | the image of one architecture: cosign signature, CycloneDX SBOM |

There is no `latest` tag: pin a version, or better its digest.

## Verify the image

With [cosign](https://docs.sigstore.dev/cosign/system_config/installation/) 3 and the GitHub CLI:

```bash
VERSION=0.1.0rc1
IMAGE=ghcr.io/tandemetry/tandemetry
REPOSITORY=tandemetry/tandemetry
WORKFLOW=$REPOSITORY/.github/workflows/release.yml
DIGEST=$(docker buildx imagetools inspect "$IMAGE:$VERSION" --format '{{.Manifest.Digest}}')
cosign verify "$IMAGE@$DIGEST" \
  --certificate-identity "https://github.com/$WORKFLOW@refs/tags/v$VERSION" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
gh attestation verify "oci://$IMAGE@$DIGEST" --repo "$REPOSITORY" \
  --signer-workflow "$WORKFLOW" --source-ref "refs/tags/v$VERSION"
gh attestation verify "oci://$IMAGE:$VERSION-amd64" --repo "$REPOSITORY" \
  --signer-workflow "$WORKFLOW" --source-ref "refs/tags/v$VERSION" \
  --predicate-type https://cyclonedx.org/bom
```

Each command exits 0 only if the release workflow produced that exact image from the tag
`v<version>`. Then give the chart the digest you verified, because a tag can move and a digest
cannot:

```bash
helm upgrade --install tandemetry deploy/helm/tandemetry -f my-values.yaml --set image.digest="$DIGEST"
```
