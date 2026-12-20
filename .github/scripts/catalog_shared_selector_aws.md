# Catalog shared-selector AWS staging

This opt-in test actor runs the three fixtures from #724 on an approved versioned AWS S3 bucket. The races park both contenders at the same pinned HEAD before releasing them in each order. The restart uses separate OS processes and the fixture route. The durable audit is read from the outbox intent with projection paused.

## Private inputs

- Run from a clean checkout of the independently approved implementation commit descended from `af312fff757db2853c73443558121afc3665aa8e`. Use the exact actor from `cargo test --locked -p arco-catalog --all-features --test catalog_shared_selector --no-run --message-format=json`. Select the executable from Cargo’s `catalog_shared_selector` compiler artifact. Keep the source, tree, lockfile and toolchain hashes, compiler, command and executable SHA-256 with the approval. The hosted loopback workflow emits the same build receipt.
- Install the independently approved, root-owned policy at `/etc/arco/catalog-shared-selector.json`. Its fields are `source_sha`, `source_tree`, `binary_sha256`, `helper_sha256`, `lockfile_sha256`, `toolchain_sha256`, `sandbox_sha256`, `sandbox_profile_sha256`, `operator_config_sha256`, `owner`, `region`, `bucket`, `endpoint`, `namespace`, `actor_principal` and `inventory_principal`. The endpoint is `https://s3.<region>.amazonaws.com`. The namespace ends with a slash. Pin the principals as `<STS Account>:<IAM RoleId>`, using the role ID portion of the observed STS `UserId` before the session suffix. Distinct session names and role ARN spellings cannot establish identity separation.
- Supply a reviewed private Python zipapp implementing the #710 operator interface with the selector contract below. Package all local dependencies in the approved digest. The operator uses the #689 read-only preflight and takes private credentials and configuration from its own approved supply. The actor receives only the short-lived STS session for the run. The evidence directory must be new, outside the repository, and accessible only to the operator.

## Native actor isolation

AWS staging requires the host's root-owned, non-writable `/usr/bin/sandbox-exec`. The host owner independently approves its SHA-256, the SHA-256 of the launcher's literal `SANDBOX_PROFILE`, and the SHA-256 of the private operator configuration in the root-owned launcher policy. Use a readable root-owned policy such as `0640` with an authorized operator group and root-owned traversable parents. The launcher enforces root ownership and forbids group and world write bits along the resolved policy path. Only the host administrator or configuration manager installs that policy. Darwin already supplies the sandbox executable.

The sandbox denies filesystem access to the operator home and run evidence except for the exact actor, its launch receipt and its fresh private working directory. Only the working directory is writable within those paths. The approved operator vault and trusted policy are denied explicitly. Store all issuer and inventory credentials, config and SSO caches in the approved vault or protected home. The launcher refuses aliased credential files and verifies the helper config is bound to that vault. The pinned helper checks the config digest supplied with each invocation. The host owner must control any other credential copies and agents, maintain the approved tool runtime, and use an account without ambient credential handles.

Before admission, the launcher exercises the bound sandbox with an absolute sentinel, an alias, and link and move attempts, then lists the exact copied actor's test entry under the same sandbox. Neither preflight receives session credentials. After admission the launcher revalidates the binding and starts the exact actor with the approved argument and environment shape. Its descendants inherit Seatbelt and the process group. The signed HTTPS client and prefix guard remain in the pinned actor.

## Operator protocol

Read one JSON request on stdin and return one JSON object on stdout. The launcher runs the approved zipapp with isolated Python and invokes no provider command itself.

- `admit` receives the approved scope and `operator_config_sha256`. Verify the pinned configuration, regional TLS, expected bucket owner, versioning and distinct role identities. Choose an unused run prefix of the form `<namespace>catalog-shared-selector-<32 lowercase hex digits>`. Admit only the scoped inline actor session. Record the observed expiry in the helper's private journal before emitting an admission receipt. Return the scope, prefix, observed principal IDs, TLS receipt, independent inventory, scoped session, `bucket_versioning`, `session_policy_sha256`, and observed `packed_policy_size`. Return owner `attestations` about the read-only inventory role and least-privilege actor role. The `actor_probes` report an empty scoped list and modeled access denials for a sibling list and actor version inventory. Absent-object behavior and provider conditional-policy behavior require separate approval and provider validation.
- `inventory` receives the same scope and config digest, with the exact prefix including its trailing slash. The launcher calls this just before starting the actor and after its group is quiescent. Return the scope, observed inventory role, owner read-only attestation, observed versioning and complete inventory. Use a separate read-only inventory identity with the approved expected bucket owner.
- Every inventory must account for all versions and delete markers in the exact requested prefix. Return a complete receipt with explicit `Prefix`, `IsTruncated: false`, `Versions`, and `DeleteMarkers`. For this bounded fixture a single nontruncated provider page suffices. Normalize an omitted AWS array to an empty array only from a successful, complete provider response. Fail on a missing response, truncation, filtering or ambiguous pagination. Preserve the provider’s keys, ETags, VersionIds and latest flags.

## Invocation

```sh
python3 -I -S -B .github/scripts/catalog_shared_selector_aws.py \
  --execute --private-helper "$APPROVED_OPERATOR_ZIPAPP" \
  --actor "$APPROVED_TEST_ACTOR" --evidence "$NEW_PRIVATE_EVIDENCE_DIR"
```

Retain the private build, admission proof and inventory, immediate pre-launch inventory and post-run inventory, actor log, session and exit receipts, and the verified qualification summary. The runner accounts for every actor SDK attempt at the HTTP execute boundary. It binds the SHA-256 of the exact request If-Match bytes, including quotes, to the ETag in the adapter version token. It rejects conditional reads before dispatch. The private operator owns the separate provider admission and inventory receipts. If an attempt fails, retain the scoped evidence and inspect it before any new run. There is no automatic cleanup or replay of the prefix.


## Recover after launcher death

Use a dedicated operator host or isolated job that lets the operator see and stop the qualification actor and its descendants. The approved actor and its route children stay in the recorded process group. The launcher allows 240 seconds for the actor and up to five seconds to retire its group. If retirement cannot be confirmed, the launcher withholds final inventory and the run fails.

After a launcher is killed or its host disappears, stop the job or locate the recorded session and process group in the private `actor-session.json`. Confirm the group belongs to this run by checking its process identity and private executable before signaling it. If death happened between spawn and receipt publication, use the job boundary and the private actor executable to identify the actor and its descendants. Send TERM to the identified group, wait at most five seconds, then send KILL to any remaining members. Check for actor and descendant quiescence for at most five more seconds. If you cannot prove quiescence, wait until the observed scoped credential expiration recorded in `launch.json`. Escalate to the staging operator if neither condition can be confirmed.

After actor and descendant quiescence or observed session expiry is confirmed, use the independent read-only inventory identity to inventory that exact run prefix. Preserve the prefix and retain every version and delete marker as recovery evidence. A subsequent qualification uses a fresh prefix and fresh admission, even if the interrupted prefix is empty.
