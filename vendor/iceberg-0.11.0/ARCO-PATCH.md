# Arco change to the iceberg 0.11.0 crates

`vendor/iceberg-0.11.0`, `vendor/iceberg-catalog-rest-0.11.0` and
`vendor/iceberg-property-macro-0.11.0` are the crates.io releases, unpacked
unchanged except for one manifest line each. No source file changed.
`Cargo.toml.orig` is kept as published (it inherits `rust-version` from the
upstream workspace). `.cargo_vcs_info.json` records the upstream commit,
apache/iceberg-rust@20eb0feddac8f40bb9e9108a0744b7f356d69480.

| Directory | Published archive SHA-256 | Only change |
|---|---|---|
| `iceberg-0.11.0` | `25dd5d1aa2fa92d2c9bc426f72bc16717a27eb73255805beb8845afcca31e58d` | `Cargo.toml` line 14: `rust-version = "1.95"` → `rust-version = "1.88"` |
| `iceberg-catalog-rest-0.11.0` | `6adef6989310849467f1d8fdccf4bdb78c736db7c06d302a3b1663a32236373b` | `Cargo.toml` line 14: `rust-version = "1.95"` → `rust-version = "1.88"` |
| `iceberg-property-macro-0.11.0` | `6de7eea6577fed2290867f7604483e3649297514b873cdac108e0cc7f783c9e1` | `Cargo.toml` line 14: `rust-version = "1.95"` → `rust-version = "1.88"` |

The SHA-256 values match the `cksum` fields of the crates.io index entries.

## Why

ADR-047 (PR #564) makes iceberg-rust the source of truth for Iceberg table
metadata. iceberg 0.11.0 declares `rust-version = "1.95"`, which tracks the
nightly toolchain upstream uses for lints; the code uses no language or
standard-library feature newer than Rust 1.88. With the declared version
lowered, Cargo resolves and builds the published source on Arco's toolchain
(`rust-toolchain.toml`, 1.88). It is not a fork.

Dependencies that need a newer Rust resolve to semver-compatible 1.88 releases
in `Cargo.lock`. fastnum 0.7.4 is new (0.7.5 needs 1.94), and aes 0.8.4 comes in
through aes-gcm 0.10. uuid 1.24.0 and roaring 0.11.3 were already locked. To
re-resolve, run `cargo update` with
`CARGO_RESOLVER_INCOMPATIBLE_RUST_VERSIONS=fallback`.

## Retirement gate

Delete when `rust-toolchain.toml` is >= 1.95. Then remove the three directories
and their entries in the workspace `Cargo.toml` (`[patch.crates-io]` and
`workspace.exclude`), and take iceberg 0.11 or newer from crates.io.

## Re-checking the vendored copy

```sh
for n in iceberg iceberg-catalog-rest iceberg-property-macro; do
  curl -sfLO "https://static.crates.io/crates/$n/$n-0.11.0.crate"
  shasum -a 256 "$n-0.11.0.crate"
  tar xzf "$n-0.11.0.crate"
  diff -r "$n-0.11.0" "<arco>/vendor/$n-0.11.0"
done
```

Each `diff` reports line 14 of `Cargo.toml` and this file (only in
`iceberg-0.11.0`, or the pointer `ARCO-PATCH.md` in the other two).
