# Experimental indexed catalog state

Shared protocol implementation extracted unchanged from the incremental catalog
probe. This crate is unpublished and is not a production ArcoStateStore adapter.
It does not issue production StateTokens, publish retained-root protection,
implement production GC/restore, or select live catalog traffic.

The standalone `experiments/incremental-catalog-probe` package re-exports this
library so existing actors, examples and qualification tests retain their API.
Catalog integration can depend on the engine without depending on its harness
or introducing a second implementation. No catalog adapter dependency is added
until that integration is implemented.

Wire domains and paths intentionally retain their experimental names. Source
relocation must not change existing object identities. Fixed format vectors are
owned here in `vectors/`; the independent Python checkers remain in the harness
and resolve these canonical files.

Run protocol unit tests with `cargo shared test --locked -p arco-indexed-state --lib`.
Run complete-record, history, lifecycle and transport checks through the harness
as documented in its README. Those fixtures do not qualify production admission.
