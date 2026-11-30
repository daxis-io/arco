# Release Process

This repository uses signed release tags, release-tag CI discipline checks, and SBOM/provenance publishing.

## Versioning

- Use SemVer tags: `vMAJOR.MINOR.PATCH` (suffixes allowed, for example `v1.2.3-rc.1`).
- Keep `CHANGELOG.md` in [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format.

## Required Release Inputs

For each release tag `vX.Y.Z`:

1. `CHANGELOG.md` must include `## [X.Y.Z] - YYYY-MM-DD` with at least one bullet.
2. `release_notes/vX.Y.Z.md` must exist and include:
   - `# Release Notes for vX.Y.Z`
   - `## Highlights`
   - `## Changelog Reference`
   - `## Verification`
3. Release notes must not contain placeholders (`TODO`, `TBD`, `PLACEHOLDER`, `XXX`).

## Pre-Release Verification

Run from repository root unless noted:

```bash
cargo xtask doctor
cargo xtask verify-integrity
cargo xtask repo-hygiene-check
cargo xtask adr-check
cargo xtask parity-matrix-check
cargo xtask proto-breaking-check
cargo xtask ci-parity
python3 .github/scripts/check_advisory_exceptions.py --check-expiry
cargo xtask uc-openapi-inventory
git diff --exit-code -- docs/guide/src/reference/unity-catalog-openapi-inventory.md
cargo xtask uc-delta-openapi-inventory
git diff --exit-code -- docs/guide/src/reference/unity-catalog-delta-openapi-inventory.md
cargo check --workspace --all-features
cargo test --workspace --all-features --exclude arco-flow --exclude arco-api
cd docs/guide && mdbook build
bash tools/check-release-tag-discipline.sh --tag vX.Y.Z
```

Also run targeted parity/API gates that mirror CI for `arco-api` and `arco-flow` before final tagging.

The advisory-exception check fails while any `deny.toml` exception is past its
review-by date, and the `Release Tag Discipline` job runs the same check on the
tag. Re-grant or remove a lapsed exception (`docs/runbooks/advisory-exceptions.md`)
before tagging.

## Release Steps

1. Prepare release docs:
   - Update `CHANGELOG.md` with `## [X.Y.Z] - YYYY-MM-DD`.
   - Add/update `release_notes/vX.Y.Z.md` using `release_notes/TEMPLATE.md`.
2. Open a PR with the release-doc updates and ensure required checks pass.
3. Merge the PR to `main` (a patch release on a maintenance line merges to its
   `release/X.Y` branch instead), then validate release-tag discipline:
   ```bash
   bash tools/check-release-tag-discipline.sh --tag vX.Y.Z
   ```
4. Create a signed, annotated tag on the release commit:
   ```bash
   git tag -s vX.Y.Z -m "vX.Y.Z"
   ```
5. Push the tag:
   ```bash
   git push origin vX.Y.Z
   ```
6. Pushing `vX.Y.Z` triggers:
   - `.github/workflows/ci.yml` release-tag discipline enforcement (changelog,
     release notes, and no advisory exception past its review-by date)
   - `.github/workflows/release-sbom.yml` for SBOM publication and provenance attestation
7. Ensure the SSH public key used for release-tag signing is present in `.github/release-signers.allowed` so CI can verify `git verify-tag`.

## Post-Release

1. Confirm release artifacts are accessible.
2. Re-open `[Unreleased]` in the changelog for follow-up changes.
3. If this is the first clean release after OSS hard-cleanup, retire the temporary archive branch:
   ```bash
   git branch -D <archive-branch-name>
   git push origin --delete <archive-branch-name>
   ```

## Evidence Policy

Transient verification evidence belongs in CI artifacts and release assets, not long-lived tracked directories.
For evidence policy details, see `docs/guide/src/reference/evidence-policy.md`.
