# Catalog shared-selector AWS staging

This opt-in test actor runs the three fixtures from #724 on an approved versioned AWS S3 bucket. The races park both contenders at the same pinned HEAD before releasing them in each order. The restart uses separate OS processes and the fixture route. The durable audit is read from the outbox intent with projection paused.

## Private inputs

- Run from a clean checkout of the independently approved implementation commit descended from `af312fff757db2853c73443558121afc3665aa8e`. Use the exact actor from `cargo test --locked -p arco-catalog --all-features --test catalog_shared_selector --no-run --message-format=json`. Select the executable from Cargo’s `catalog_shared_selector` compiler artifact. Keep the source, tree, lockfile and toolchain hashes, compiler, command and executable SHA-256 with the approval. The hosted loopback workflow emits the same build receipt.
- Install the independently approved, root-owned policy at `/etc/arco/catalog-shared-selector.json`. Its fields are `source_sha`, `source_tree`, `binary_sha256`, `helper_sha256`, `owner`, `region`, `bucket`, `endpoint`, `namespace`, `actor_principal` and `inventory_principal`. The endpoint is `https://s3.<region>.amazonaws.com`. The namespace ends with a slash. Pin the two canonical IAM principals so two sessions of one role cannot satisfy the separation.
- Supply a reviewed private Python zipapp implementing the #710 operator interface with the selector contract below. Package all local dependencies in the approved digest. The operator uses the #689 read-only preflight and takes private credentials and configuration from its own approved supply. The actor receives only the short-lived STS session for the run. The evidence directory must be new, outside the repository, and accessible only to the operator.

## Operator protocol

Read one JSON request on stdin and return one JSON object on stdout. The launcher runs the approved zipapp with isolated Python and invokes no provider command itself.

- `admit` receives the seven scope fields from `owner` through `inventory_principal`. Verify the bucket owner, region, versioning and certificate-verified regional TLS. Choose an unused run prefix of the form `<namespace>catalog-shared-selector-<32 lowercase hex digits>`. Use only the inventory principal for version listing. Issue an STS session for the exact run prefix with object reads and conditional fixture PUTs only, plus the confined list access needed for the admission probes. Exclude delete, object-version listing, sibling access, and all bucket mutations. Verify caller identity and the effective restrictions. Return `scope`, `prefix` without trailing slash, both observed principal IDs in `actor_principal` and `inventory_principal`, `tls` with `endpoint` and `version`, `inventory`, Unix seconds `expires`, and `session` with the three standard AWS STS variables. Return `admission` matching the runner’s `PROOF` only after all checks pass. Admission probes use reads.
- `inventory` receives the same scope with `prefix` including a trailing slash. The launcher calls this immediately before starting the actor and again after it stops. Use the pinned read-only inventory principal with the approved expected bucket owner. Return the unchanged `scope`, the observed `inventory_principal`, `separate_inventory_identity: true`, `inventory_read_only: true`, and `inventory`.
- Both inventories must account for all versions and delete markers in the exact requested prefix. Return a complete receipt with explicit `Prefix`, `IsTruncated: false`, `Versions`, and `DeleteMarkers`. For this bounded fixture a single nontruncated provider page suffices. Normalize an omitted AWS array to an empty array only from a successful, complete provider response. Fail on a missing response, truncation, filtering or ambiguous pagination. Preserve the provider’s keys, ETags, VersionIds and latest flags.

## Invocation

```sh
PYTHONDONTWRITEBYTECODE=1 python3 .github/scripts/catalog_shared_selector_aws.py \
  --execute --private-helper "$APPROVED_OPERATOR_ZIPAPP" \
  --actor "$APPROVED_TEST_ACTOR" --evidence "$NEW_PRIVATE_EVIDENCE_DIR"
```

Retain the private build, admission proof and inventory, immediate pre-launch inventory and post-run inventory, actor log and exit receipts, and the verified qualification summary. The runner accounts for every actor SDK attempt at the HTTP execute boundary. The private operator owns the separate provider admission and inventory receipts. If an attempt fails, retain the scoped evidence and inspect it before any new run. There is no automatic cleanup or replay of the prefix.
