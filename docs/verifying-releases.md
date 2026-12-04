# Verifying a release

For anyone deploying ReceiptDB who wants to confirm that the image they run, and the Helm chart that installs it, are
the ones the project's release workflow built, unchanged, before they reach a cluster. How releases are made is [releases.md](releases.md); how to
report a security problem is [SECURITY.md](../SECURITY.md).

## What is signed

Every Community release image, `ghcr.io/counterfoillabs/receiptdb`, and every release's Helm chart,
`ghcr.io/counterfoillabs/charts/receiptdb`, is signed by the public repository's release workflow as it is published,
with [Sigstore](https://www.sigstore.dev/)'s keyless signing:

- **No key to leak.** The signature is made with a short-lived certificate that Sigstore issues to the release
  workflow's own GitHub identity: the repository, the workflow file and the release tag. No long-lived signing key
  exists, so none can be stolen or misused.
- **Public and permanent.** Each signature is recorded in Sigstore's public transparency log, so anyone can see when
  a release was signed and by which workflow.
- **By digest.** The workflow signs the image's digest, which names its exact content, and each platform's image
  inside it (amd64 and arm64); the chart is signed by its own digest the same way. The image's software bill of materials (SPDX) and SLSA build provenance are part of
  that signed image, so they are covered by the same signature.
- **Checked before release.** The workflow verifies its own signature with the commands below, as you would; if either
  doesn't verify, the workflow stops before the Python and npm packages and the GitHub release for that version are
  published.

## Verify the image

Install [cosign](https://docs.sigstore.dev/cosign/system_config/installation/) 3 or later, then, for release
`1.0.0-rc.1`:

```bash
cosign verify ghcr.io/counterfoillabs/receiptdb:1.0.0-rc.1 \
  --certificate-identity https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/tags/v1.0.0-rc.1 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The examples name the release these pages were published with. For another release, change the version in both
places: each release is checked the same way with its own tag (for 1.0.0, `1.0.0` and `refs/tags/v1.0.0`). The floating tag
`:1.0` points at the latest 1.0 patch release, whose tag is in the identity, so verify it with the 1.x pattern below.

The command exits 0 and prints the verified signature's details when the image was signed by that workflow for that
tag. It fails if the image is unsigned, was changed after signing, or was signed by any other repository, workflow or
tag. To pin what you deploy, use the digest it verified (`ghcr.io/counterfoillabs/receiptdb@sha256:...`) in place of
the tag; in the Helm chart, that is `image.digest` ([ops/deploy.md](ops/deploy.md#kubernetes-helm)).

**Any 1.x release.** To accept every release of the 1.x line from the release workflow, for example in a deployment
pipeline, match the identity with a pattern instead:

```bash
cosign verify ghcr.io/counterfoillabs/receiptdb:1.0.0-rc.1 \
  --certificate-identity-regexp '^https://github\.com/counterfoillabs/receiptdb/\.github/workflows/release\.yml@refs/tags/v1\.' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The same identity and issuer are what an admission policy checks if your cluster verifies signatures before it runs
an image. Verification needs cosign 3 or later, or a tool that reads the signature format cosign 3 writes: the
signature is stored beside the image as an OCI referrer, and a tool that looks only for the older `.sig` tag will
report the image as unsigned.

## Verify the chart

The chart is checked the same way, with the same identity and issuer, for release `1.0.0-rc.1`:

```bash
cosign verify ghcr.io/counterfoillabs/charts/receiptdb:1.0.0-rc.1 \
  --certificate-identity https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/tags/v1.0.0-rc.1 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

For another release, change the version in both places. It exits 0 when the chart was signed by that workflow for
that tag, and fails if it is unsigned, was changed after signing, or was signed by any other repository, workflow or
tag. The 1.x pattern above works for the chart too.

## If a check fails

**Don't deploy it.** Keep the image or chart out of the cluster (an admission policy refuses it for you) and go on
running the release you have. Then rule out the command: the version is right in both places, the tag exists in the
registry, and cosign is version 3 or later (an older one reports a signed image as unsigned). If the check still
fails, treat it as a security problem and report it privately, as [SECURITY.md](../SECURITY.md) describes, with the
command you ran, its output, and the digest the registry gave you (`docker buildx imagetools inspect <image>:<tag>`
for an image, `helm pull` for the chart). Don't open a public issue.

## What isn't signed

**ReceiptDB Enterprise's image, `ghcr.io/counterfoillabs/receiptdb-ee`, is not signed.** It is built by a separate
release workflow that doesn't sign, so `cosign verify` reports it as unsigned, and an admission policy that requires
the identity above refuses it. Where such a policy runs, exempt that one image by name, and pin it by digest
(`image.digest`, [ops/deploy.md](ops/deploy.md#kubernetes-helm)) so every pod runs the image you pulled through your registry credentials.
The Helm chart that installs Enterprise is the Community chart, signed as above.

## The Python package

The `receiptdb` package is published to PyPI from the same release workflow through trusted publishing: no password
or token is stored for it, and PyPI records the workflow that published each file.
