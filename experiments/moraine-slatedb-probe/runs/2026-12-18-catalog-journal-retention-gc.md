# Catalog journal retention and GC gate

Date: 2026-12-18

This phase separates the deterministic retention invariant from provider-side
reclamation. The local invariant passes. The object-store deletion gate is
blocked until the journal has a lifecycle owner and a writer-fencing protocol;
no provider object was deleted by this phase.

## Identity and scope

- Source commit: `66c20dd4`
- Local test: `retained_tokens_survive_selected_pack_and_orphan_reclamation`
- Provider target: the journal S3 prefix used by the 2026-12-17 sustained pilot
- Provider result: not run; AWS SSO device authorization remained pending

The local test creates retained revisions 1 through 3, selects revisions 1 and
2 in an immutable pack, prepares a stale pack for revision 3, and lets a later
HEAD update make that pack unselected. It then verifies all of the following:

1. deleting the selected pack is refused;
2. exact reads at retained revisions 1, 2, and 3 work before reclamation;
3. the unselected stale pack can be reclaimed; and
4. the same exact reads still work after reclamation.

This is a deterministic model test. It does not establish S3 delete semantics,
retained-token discovery, or concurrent writer behavior.

## Why the provider gate is blocked

`ObjectJournalAuthority` uses `ScopedAuthorityStore`. That capability exposes
authority reads, HEAD metadata, and create-only or version-matched writes. It
intentionally exposes no enumeration or deletion. This is the correct boundary
for the commit path: adding an unconditional delete there would allow a state
writer to become a lifecycle owner without a reclamation protocol.

Arco has a separate legacy `GarbageCollector` and retention coordinator, but
that collector knows the legacy snapshot and ledger layout. It does not yet
understand journal HEAD pack references, journal revision tokens, stale pack
publishers, or the journal's immutable pack identities. Reusing it for this
experiment would create the appearance of GC safety without proving the
journal-specific race.

## Required implementation before provider deletion

The next implementation should add a journal-specific lifecycle path, separate
from `ObjectJournalAuthority`:

1. Inventory a coherent HEAD, selected pack references, retained-token or
   checkpoint pins, and candidate pack objects. Fail closed if HEAD changes or
   any referenced object cannot be validated.
2. Coordinate a root retention epoch or lease with journal writers. Writers
   must observe the fence in the same authority protocol; merely acquiring the
   existing legacy GC lock is insufficient.
3. Revalidate HEAD and all pins immediately before deletion. Delete only an
   unselected, unpinned, age-eligible object through a lifecycle-scoped
   capability. Preserve the provider's version/delete-marker behavior in the
   result.
4. Exercise a prepared stale pack across GC, a GC crash and restart, a retained
   token across pack consolidation, and a versioned S3 bucket. A stale publisher
   must not be able to reselect reclaimed input or publish against a reclaimed
   predecessor.

Until those checks exist, the correct state is `blocked`, not `passed`: the
local selected-versus-orphan invariant is green, while provider reclamation,
retained-token protection, and stale-publisher fencing remain untested.
