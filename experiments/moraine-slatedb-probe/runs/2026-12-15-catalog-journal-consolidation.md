# Catalog journal pack consolidation phase

Date: 2026-12-15

This phase closes the implementation gap exposed by the matched S3 pilot: the
object-store journal can now consolidate selected immutable packs without
changing the catalog authority model. The provider follow-up was not run
because AWS authentication failed before prefix admission.

## Implementation

Source commit: `4bc605edf677e5d2d5e76e0ca292ae33e2a8a525`

The object-store authority now exposes `consolidate_packs()`. It:

1. pins HEAD and loads every selected pack;
2. validates the complete selected history plus the inline tail;
3. publishes one create-only immutable pack containing the selected-pack
   interval;
4. conditionally replaces all selected pack references in the same HEAD.

If the HEAD CAS loses, the new pack is unselected and remains a cleanup
candidate. If the deterministic replacement already exists, its bytes must
match exactly. The inline tail and latest logical revision are unchanged.

The actor exposes this as `journal-consolidate`, and the matched campaign has
an opt-in `--consolidate-every N` mode. The eight-pair follow-up would
consolidate before pair five, then continue packing through pair eight.

## Local gate

`tests/object_journal.rs::consolidation_reduces_selected_packs_and_preserves_exact_history`
passed. It creates three packs, consolidates them, reopens the object-store
authority, and reads every retained revision by its original witness. The
focused object-journal suite passed 4/4, and the catalog contract test passed
1/1. Clippy with warnings denied, formatting, Python runner tests, and Python
syntax checks were also green.

## Provider gate status

The clean follow-up was prepared with:

- source commit: `4bc605edf677e5d2d5e76e0ca292ae33e2a8a525`;
- actor SHA-256: `e3fd8cfa44b584423b909fa152e849a88ac35b6bec0bcabf9878eade4f97756f`;
- intended prefix:
  `conformance/s3/moraine-one-put-20261215-journal-campaign-consolidation-4bc605ed`;
- private evidence:
  `/Users/ethanurbanski/arco-performance-evidence/20261215-catalog-journal-campaign-consolidation`.

The runner failed during temporary-role issuance with AWS CLI exit 255. A
read-only diagnostic identified the cause as `Token has expired and refresh
failed` for the configured SSO profile. No actor process ran and no S3 object
was admitted; the evidence directory contains only target metadata and the
scoped session policy.

After `aws sso login --profile default` succeeds, rerun:

```sh
AWS_CONFIG_FILE=/Users/ethanurbanski/.aws/config \
AWS_SHARED_CREDENTIALS_FILE=/dev/null \
AWS_EC2_METADATA_DISABLED=true \
AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true \
python3 -B scripts/tests/catalog_journal_campaign.py \
  /private/tmp/arco-catalog-journal-loopback-target/debug/examples/catalog_journal_s3 \
  --base-target /Users/ethanurbanski/arco-performance-evidence/20261211-moraine-provider/s3-recovery/target.json \
  --prefix conformance/s3/moraine-one-put-20261215-journal-campaign-consolidation-4bc605ed-rerun \
  --pairs 8 --consolidate-every 4 --actor-timeout 45 \
  --evidence /Users/ethanurbanski/arco-performance-evidence/20261215-catalog-journal-campaign-consolidation-rerun
```

This phase therefore has a passed implementation/local-correctness gate and
a blocked provider gate. It does not establish consolidation latency, request
amortization, GC safety, or sustained progress on S3.
