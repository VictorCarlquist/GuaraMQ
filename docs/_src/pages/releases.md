# Releases and upgrades

Every GuaraMQ release is automated from a git tag. Pushing `vX.Y.Z` triggers CI to run the full test suite, build multi-architecture images (`amd64` and `arm64`), scan for vulnerabilities, sign the artifacts, and publish the GitHub Release. No release is ever built manually on a laptop.

## Images

Container images are published to the GitHub Container Registry:

```bash
docker pull ghcr.io/victorcarlquist/guaramq:0.4.0
```

| Tag | Points to | Mutable? |
|---|---|---|
| `0.4.0` | Exactly that release | Never |
| `0.4` | The latest `0.4.x` release | Yes, updated on every patch |
| `latest` | The newest stable release | Yes |
| `0.4.0-rc.1` | A release candidate | Never; does not move `0.4` or `latest` |
| `edge` | The latest commit on `main` | Yes, updated on every merge |
| `sha-3f76433` | A specific commit on `main` | Never |

In production, always pin the full version (`0.4.0`) or, even better, the immutable digest (`ghcr.io/victorcarlquist/guaramq@sha256:...`). Reserve `latest` and `edge` for local development.

!!! note
    There is no floating `0` tag while GuaraMQ is in `0.x`, because minor releases during `0.x` may introduce breaking changes.

The container image is distroless: it contains only `glibc` and the `guaramq` binary—no shell, no package manager, and no OpenSSL (TLS is handled by `rustls`). It runs as the `nonroot` user (UID `65532`), stores data in `/data`, and is roughly 17 MB to download.

## What is checked before a release

Before a release is published, the pipeline verifies:

- **Code quality and tests**: Clippy, unit tests, and the full end-to-end test suite (running against PostgreSQL and an S3 server).
- **Vulnerability scanning**: Trivy scans both `Cargo.lock` and the final container image; any `HIGH` or `CRITICAL` advisory with an available fix blocks the release.
- **Auditable binary**: The binary is compiled with `cargo auditable`, allowing scanners to inspect the Rust crates embedded in the executable—not just OS-level packages.
- **Tag integrity**: The git tag must match the version in `Cargo.toml` and point to a commit on `main`.

## Verifying an image

Images are signed with [cosign](https://docs.sigstore.dev/) in keyless mode. Rather than relying on a static key that could leak, the signature cryptographically attests that the image was built by this repository's image workflow from the corresponding git tag:

```bash
cosign verify ghcr.io/victorcarlquist/guaramq:0.4.0 \
  --certificate-identity-regexp '^https://github.com/VictorCarlquist/GuaraMQ/\.github/workflows/image\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Every image also ships with an SBOM and a build provenance attestation:

```bash
docker buildx imagetools inspect ghcr.io/victorcarlquist/guaramq:0.4.0 --format '{{ json .SBOM }}'
```

## Versions

GuaraMQ follows [SemVer](https://semver.org). For a message broker, compatibility covers more than client APIs—it also encompasses the **on-disk data format** and the **inter-node cluster protocol**:

| Release | Data on disk | Cluster protocol | Rolling upgrade |
|---|---|---|---|
| Patch (`0.4.0` → `0.4.1`) | Unchanged | Unchanged | Yes |
| Minor, while `0.x` (`0.2` → `0.3`) | May change; reads the previous minor | May change | Check the release notes |
| Major, from `1.0` | May require a migration | May change | Follow the steps in the release notes |

Compatibility guarantees that never change:

- A new version always opens data written by the previous minor release. You never need to restore a backup to upgrade one step.
- Skipping minor versions (`0.2` → `0.4`) is not supported: upgrade sequentially through `0.3`.
- Downgrades are not supported once the new version has written to the data directory. Take a [backup](backup.html) before upgrading.

## Upgrading a cluster

For a patch release, or a minor release whose notes confirm rolling upgrade support:

1. Upgrade followers one at a time, waiting for each node to rejoin its group (`GET /admin/cluster`) before upgrading the next.
2. Upgrade the leader last so leadership transfers cleanly to an already-upgraded node.

If the release notes state that a rolling upgrade is not supported, stop the entire cluster, upgrade all nodes, and start the cluster back up.

## Security fixes

Dependabot updates base images and Rust crates every week, and every merge to `main` publishes a fresh `edge` image. When an advisory affects GuaraMQ, the fix is released as a new patch version. Published tags are never rebuilt or overwritten—`0.4.0` always refers to the exact same bytes.

## Cutting a release (maintainers)

```bash
# 1. Bump the version in Cargo.toml and, for a minor or major, write its notes in
#    .github/release-notes/X.Y.Z.md (is the upgrade rolling?); merge it into main
# 2. Tag the merge commit and push the tag
git switch main && git pull
git tag -s v0.2.0 -m "GuaraMQ 0.2.0"
git push origin v0.2.0
```

To publish a release candidate, tag `v0.2.0-rc.1` (`Cargo.toml` can already be set to `0.2.0`). The release workflow rejects any tag that does not match `Cargo.toml` or is not on `main`.
