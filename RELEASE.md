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

## Release Gates

`release-sbom.yml` waits for the tag's `ci.yml` run and its Release Tag Discipline job. That run includes `cargo deny check advisories`, the advisory-exception shape check and, in Release Tag Discipline, the exception expiry check, which fails while any `deny.toml` exception is past its `review-by` date. It does not include the Python audits, the packaged integration profile or live R2 qualification. Before pushing a tag, confirm that each gate below passed for the exact commit to be tagged, and link the evidence in the release notes or the GitHub release description. Scheduled runs use the head of `main` and `workflow_dispatch` runs use the head of the branch they name, so hold other merges to `main` until the tag is pushed, or push a release branch at the release commit and dispatch the gate workflows on it.

1. Security Audit: a passing `.github/workflows/security-audit.yml` run on the release commit that started on the same UTC day as the tag push, either that day's scheduled run or a `workflow_dispatch` run started just before tagging. An earlier run does not count: the expiry check compares `review-by` dates with the run date, and the advisory databases change over time. It runs `cargo deny check advisories`, `python3 .github/scripts/check_advisory_exceptions.py --check-expiry`, the bans, licenses and sources policy, and both Python audits. An advisory exception past its `review-by` date fails this gate; renew it with fresh evidence or remove it before tagging (`docs/runbooks/advisory-exceptions.md`). To check a planned release date in advance, add `--today <YYYY-MM-DD>` to the expiry check.
2. Packaged integration profile: a passing `.github/workflows/independent-integration-profile.yml` run on the release commit, from its push to `main` or from `workflow_dispatch`.
3. Live provider qualification: CI proves the storage adapters against local emulators only. A release that claims a live provider profile, such as Cloudflare R2, needs an owner-run, owner-reviewed live campaign on the exact commit to be tagged. Live campaigns run in the private operations repository, not in this repository's CI. Without one, the release notes or the GitHub release description must state that the profile is unqualified for that release. `docs/runbooks/provider-qualification-030.md` records the current public status.

## Release Steps

1. Prepare release docs:
   - Assemble notable changes since the previous release in `CHANGELOG.md` under
     `## [X.Y.Z] - YYYY-MM-DD`. Ordinary PRs do not update the changelog.
   - Add/update `release_notes/vX.Y.Z.md` using `release_notes/TEMPLATE.md`.
   - For a new minor or major release line, update the Supported Versions table in `SECURITY.md` to match the support policy stated there.
2. Open a PR with the release-doc updates and ensure required checks pass.
3. Merge the PR to `main`, confirm the [release gates](#release-gates) for the merge commit, then validate release-tag discipline:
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

### Recovering a partial container image publish

If `release-sbom.yml` fails after its image builds, re-run only the failed jobs of that same run. Re-running them reuses the pushed build digests, so the publish job computes the same index bytes. It then finds the version tag already naming exactly that index, or creates it, and carries on.

Do not start a full re-run, a new dispatch or a new tag push for a version whose image tag already exists. A rebuild records new BuildKit provenance, so it produces a different index. The publish job then refuses to move the existing tag and fails closed. To ship a changed image, cut a new version.

## Post-Release

1. Confirm release artifacts are accessible.
2. If this is the first clean release after OSS hard-cleanup, retire the temporary archive branch:
   ```bash
   git branch -D <archive-branch-name>
   git push origin --delete <archive-branch-name>
   ```

## Evidence Policy

Transient verification evidence belongs in CI artifacts and release assets, not long-lived tracked directories.
For evidence policy details, see `docs/guide/src/reference/evidence-policy.md`.
