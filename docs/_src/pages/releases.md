# Releases and upgrades

Every release is a git tag. Pushing `vX.Y.Z` runs the tests, builds the image for amd64 and arm64, scans it, signs it and publishes the GitHub Release. Nobody builds a release on a laptop.

## Images

Images live in the GitHub Container Registry:

```bash
docker pull ghcr.io/victorcarlquist/guaramq:0.3.0
```

| Tag | Points to | Moves? |
|---|---|---|
| `0.2.1` | exactly that release | never |
| `0.2` | the newest `0.2.x` | yes, on every patch |
| `latest` | the newest stable release | yes |
| `0.3.0-rc.1` | a release candidate | never; does not move `0.2` or `latest` |
| `edge` | the last commit on `main` | on every merge |
| `sha-3f76433` | one commit on `main` | never |

In production, pin the full version (`0.2.1`), or better, the digest (`ghcr.io/victorcarlquist/guaramq@sha256:...`). `latest` and `edge` are for your laptop.

> there is no `0` tag while the version is 0.x: in 0.x a minor can break things.

The image is distroless: glibc and the `guaramq` binary, no shell, no package manager, no OpenSSL (TLS is rustls). It runs as the `nonroot` user (uid 65532), keeps data in `/data` and weighs about 17 MB to download.

## What is checked before a release

- Clippy, unit tests and the whole e2e suite (with PostgreSQL and an S3 server).
- Trivy on `Cargo.lock` and on the image: a HIGH or CRITICAL advisory that has a fix blocks the release.
- The binary is built with `cargo auditable`, so scanners also see the crates compiled into it, not just the OS packages.
- The tag must match the version in `Cargo.toml` and point to a commit on `main`.

## Verifying an image

Images are signed with [cosign](https://docs.sigstore.dev/) in keyless mode: the signature says "built by the image workflow of this repository, from this tag". There is no key to leak.

```bash
cosign verify ghcr.io/victorcarlquist/guaramq:0.3.0 \
  --certificate-identity-regexp '^https://github.com/VictorCarlquist/GuaraMQ/\.github/workflows/image\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Each image also carries an SBOM and a build provenance attestation:

```bash
docker buildx imagetools inspect ghcr.io/victorcarlquist/guaramq:0.3.0 --format '{{ json .SBOM }}'
```

## Versions

GuaraMQ follows [SemVer](https://semver.org). For a broker, "compatible" means more than the API: it means the **data on disk** and the **protocol between cluster nodes**.

| Release | Data on disk | Cluster protocol | Rolling upgrade |
|---|---|---|---|
| patch (`0.2.0` → `0.2.1`) | unchanged | unchanged | yes |
| minor, while 0.x (`0.2` → `0.3`) | may change; reads the previous minor | may change | the release notes say |
| major, from 1.0 | may need a migration | may change | the release notes have the steps |

Rules that never change:

- A new version always opens the data of the previous minor. You never have to restore a backup to upgrade one step.
- Skipping minors (`0.2` → `0.4`) is not supported: go through `0.3`.
- Downgrades are not supported once the new version wrote to the data directory. Take a [backup](backup.html) before upgrading.

## Upgrading a cluster

For a patch, or a minor whose notes say rolling upgrades are supported:

1. Upgrade one follower at a time. Wait until it is back in the group (`GET /admin/cluster`) before the next one.
2. Upgrade the leader last. Leadership moves to an upgraded node.

If the notes say the upgrade is not rolling, stop the whole cluster, upgrade every node, then start it again.

## Security fixes

Base images and crates are bumped by Dependabot every week. Every merge publishes `edge`. When a fix matters (an advisory that affects GuaraMQ), it ships as a new patch release: a published tag is never rebuilt, so `0.2.1` is the same bytes forever.

## Cutting a release (maintainers)

```bash
# 1. bump the version in Cargo.toml and, for a minor or major, write its notes in
#    .github/release-notes/X.Y.Z.md (is the upgrade rolling?); merge it to main
# 2. tag the merge commit and push the tag
git switch main && git pull
git tag -s v0.2.0 -m "GuaraMQ 0.2.0"
git push origin v0.2.0
```

For a release candidate, tag `v0.2.0-rc.1` (Cargo.toml can already say `0.2.0`). The workflow refuses a tag that does not match `Cargo.toml` or that is not on `main`.
