use super::*;

const STEADY: &str = include_str!("../synthetic-hold-steady-v3.json");
const HOLD: &str = include_str!("../synthetic-hold-v4.json");
const EVIDENCE: &[u8] = b"Unsigned synthetic drain fixture.\n";
const BASE_GENERATION: &str = "184467440737095516160";

async fn read_hold_wire(
    wire: &str,
    observed: Option<&str>,
    expected: ExpectedGeneration,
) -> Result<Result<HeldUnverified>> {
    let fixture = Fixture::new()?;
    let reviewed = fixture.reviewed()?;
    let mut state = registry(fixture);
    state.raw_current = Some(wire.to_owned());
    state.generation = observed.map(str::to_owned);
    with_registry(state, 3, async |addr| {
        let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
        let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
        let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
        reviewed
            .observe_activation_hold(&scope, expected, &registry, &catalog)
            .await
    })
    .await
}

#[tokio::test]
async fn observes_exact_hold_and_version_without_extra_requests() -> Result<()> {
    let parsed: ActivationHoldRecord = decode_wire(HOLD.as_bytes())?;
    assert_eq!(to_canonical_bytes(&parsed.steady)?, STEADY.as_bytes());
    assert!(HOLD.contains(&format!(r#""steady":{STEADY}"#)));
    let fixture = Fixture::new()?;
    assert_eq!(to_canonical_bytes(&fixture.current)?, STEADY.as_bytes());
    let reviewed = fixture.reviewed()?;
    assert_eq!(reviewed.digest, parsed.steady.identity_sha256);
    let workspaces = reviewed
        .identity
        .scopes
        .iter()
        .map(|binding| {
            Ok(binding
                .scope
                .authority_scope()?
                .workspace_id()
                .context("workspace")?
                .to_owned())
        })
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(workspaces, ["gamma", "beta", "alpha"]);
    assert_eq!(
        parsed.hold.target.binding.storage_bucket,
        "gs://example-catalog"
    );

    let expected = expected()?;
    for generation in ["42", "42", "900"] {
        let held = read_hold_wire(HOLD, Some(generation), expected).await??;
        assert_eq!(held.held_registry_generation, generation);
        assert_eq!(held.base_registry_generation, BASE_GENERATION);
        assert_eq!(
            held.activation_attempt_id,
            Uuid::parse_str("55555555-5555-4555-8555-555555555555")?
        );
        assert_eq!(held.deployment, expected);
        assert_eq!(
            held.drain_evidence_sha256,
            hex::encode(Sha256::digest(EVIDENCE))
        );
    }
    Ok(())
}

#[tokio::test]
async fn hold_and_steady_readers_refuse_each_others_records() -> Result<()> {
    let fixture = Fixture::new()?;
    let reviewed = fixture.reviewed()?;
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let expected = expected()?;
    for (wire, accepted) in [(HOLD.to_owned(), false), (format!(" {STEADY}\n"), true)] {
        let mut state = registry(fixture.clone());
        state.raw_current = Some(wire);
        let result = with_registry(state, 3, async |addr| {
            let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
            let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
            reviewed.verify(&scope, expected, &registry, &catalog).await
        })
        .await?;
        assert_eq!(result.is_ok(), accepted);
    }
    assert!(read_hold_wire(STEADY, Some("42"), expected).await?.is_err());

    let mut state = registry(fixture);
    state.raw_current = Some(HOLD.to_owned());
    let cas = with_registry(state, 3, async |addr| {
        let registry = GcsStorageBackend::for_loopback_tests(REGISTRY, addr)?;
        let catalog = GcsStorageBackend::for_loopback_tests(CATALOG, addr)?;
        RegistryCas::observe(&reviewed, &scope, expected, registry, &catalog).await
    })
    .await?;
    assert!(cas.is_err());
    Ok(())
}

#[tokio::test]
async fn refuses_malformed_or_crossed_holds() -> Result<()> {
    let held: Value = serde_json::from_str(HOLD)?;
    let expected = expected()?;
    for (pointer, value) in [
        ("/version", json!(3)),
        ("/state", json!("steady")),
        ("/steady/version", json!(4)),
        ("/steady/state", json!("transitioning")),
        ("/steady/identitySha256", json!("a".repeat(64))),
        ("/hold/target", held["steady"]["scopes"][1].clone()),
        (
            "/hold/target/generation",
            held["steady"]["scopes"][1]["generation"].clone(),
        ),
        (
            "/hold/target/binding/storageBucket",
            json!("example-catalog"),
        ),
        (
            "/hold/deploymentAttemptId",
            json!("aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"),
        ),
        (
            "/hold/activationAttemptId",
            json!("AAAAAAAA-AAAA-4AAA-AAAA-AAAAAAAAAAAA"),
        ),
        ("/hold/activationAttemptId", json!(Uuid::nil())),
        ("/hold/drainEvidenceSha256", json!("A".repeat(64))),
        ("/hold/drainEvidenceSha256", json!("a".repeat(63))),
        ("/hold/baseRegistryGeneration", json!("42")),
        ("/hold/baseRegistryGeneration", json!("0")),
        ("/hold/baseRegistryGeneration", json!("01")),
        ("/hold/baseRegistryGeneration", json!("+1")),
        ("/hold/baseRegistryGeneration", json!("1 ")),
        ("/hold/baseRegistryGeneration", json!(1)),
    ] {
        let mut crossed = held.clone();
        *crossed.pointer_mut(pointer).context("fixture pointer")? = value;
        assert!(
            read_hold_wire(&crossed.to_string(), Some("42"), expected)
                .await?
                .is_err(),
            "{pointer}"
        );
    }
    for stale in [
        ExpectedGeneration {
            attempt_id: Uuid::nil(),
            ..expected
        },
        ExpectedGeneration {
            generation: Uuid::nil(),
            ..expected
        },
    ] {
        assert!(read_hold_wire(HOLD, Some("42"), stale).await?.is_err());
    }
    for generation in [None, Some("0"), Some("042"), Some("+42")] {
        assert!(read_hold_wire(HOLD, generation, expected).await?.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn refuses_ambiguous_noncanonical_and_oversized_wire_bytes() -> Result<()> {
    let expected = expected()?;
    let base_width_at_limit = MAX_RECORD_BYTES - HOLD.len() + BASE_GENERATION.len();
    let at_limit = HOLD.replace(BASE_GENERATION, &"1".repeat(base_width_at_limit));
    assert_eq!(at_limit.len(), MAX_RECORD_BYTES);
    read_hold_wire(&at_limit, Some("42"), expected).await??;
    let over_limit = HOLD.replace(BASE_GENERATION, &"1".repeat(base_width_at_limit + 1));
    let Err(error) = read_hold_wire(&over_limit, Some("42"), expected).await? else {
        anyhow::bail!("oversized canonical hold was accepted");
    };
    assert!(format!("{error:#}").contains("bounded read limit"));

    for wire in [
        format!(" {HOLD}"),
        format!("{HOLD}\n"),
        HOLD.replacen(r#""steady":{"#, r#""steady": {"#, 1),
        HOLD.replacen(r#""hold":{"#, r#""hold":{"unknown":0,"#, 1),
        HOLD.replacen(r#""steady":{"#, r#""steady":{"unknown":0,"#, 1),
        HOLD.replacen(r#""hold":{"#, r#""hold":{"baseRegistryGeneration":"1","#, 1),
        HOLD.replacen(r#""steady":{"#, r#""steady":{"version":3,"#, 1),
        HOLD.replacen(
            r#""target":{"#,
            r#""target":{"generation":"11111111-1111-4111-8111-111111111111","#,
            1,
        ),
        HOLD.replacen(r#""allocationId":"#, r#""unknown":0,"allocationId":"#, 1),
    ] {
        assert_ne!(wire, HOLD);
        assert!(read_hold_wire(&wire, Some("42"), expected).await?.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn refuses_untrusted_clients_and_mismatched_current_allocation_or_claim() -> Result<()> {
    let fixture = Fixture::new()?;
    let reviewed = fixture.reviewed()?;
    let scope = AuthorityScope::workspace("tenant-a", "alpha")?;
    let expected = expected()?;
    for change in [
        "registry client",
        "catalog client",
        "bucket string",
        "claim",
        "credentials",
    ] {
        let mut state = registry(fixture.clone());
        state.raw_current = Some(HOLD.to_owned());
        if change == "bucket string" {
            state.fixture.allocation["allocation"]["storage_bucket"] = json!(CATALOG);
            state.fixture.claim["allocation"]["storage_bucket"] = json!(CATALOG);
        }
        if change == "claim" {
            state.fixture.claim["allocation"]["adopt_existing"] = json!(false);
        }
        let reads = if matches!(change, "bucket string" | "claim") {
            2
        } else {
            0
        };
        let result = with_registry(state, reads, async |addr| {
            if change == "credentials" {
                let override_key = json!({
                    "gcs_base_url": format!("http://{addr}"),
                    "disable_oauth": true
                });
                return reviewed
                    .read_activation_hold(&scope, expected, &override_key.to_string(), "")
                    .await;
            }
            let registry = GcsStorageBackend::for_loopback_tests(
                if change == "registry client" {
                    CATALOG
                } else {
                    REGISTRY
                },
                addr,
            )?;
            let catalog = GcsStorageBackend::for_loopback_tests(
                if change == "catalog client" {
                    REGISTRY
                } else {
                    CATALOG
                },
                addr,
            )?;
            reviewed
                .observe_activation_hold(&scope, expected, &registry, &catalog)
                .await
        })
        .await?;
        assert!(result.is_err(), "{change}");
    }
    Ok(())
}
