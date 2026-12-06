# Arco change to iceberg-property-macro 0.11.0

The crates.io release, unpacked unchanged except for `Cargo.toml` line 14:
`rust-version = "1.95"` → `rust-version = "1.88"`. No source file changed.

Why, the archive checksums, how to re-check the copy and when to delete it:
see `../iceberg-0.11.0/ARCO-PATCH.md`. Retirement gate: delete when
`rust-toolchain.toml` is >= 1.95.
