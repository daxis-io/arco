//! Verify the offline boundary without process-wide environment changes.

use super::*;
use serde_json::{Value, json};
use uuid::Uuid;

fn request(command: &Value) -> Result<IdentityRequest> {
    let value = json!({
        "tenant":"acme", "operator":"bootstrap", "issuer":"https://issuer", "claim":"sub",
        "key": Uuid::now_v7(), "command": command,
    });
    read_request(serde_json::to_vec(&value)?.as_slice())
}

fn catalog() -> IndexedCatalogConfig {
    IndexedCatalogConfig {
        tenant_id: "acme".into(),
        workspace_id: "accounts".into(),
        metastore_id: "accounts".into(),
        registry_bucket: "s3://registry".into(),
        operation_id: Uuid::now_v7(),
    }
}

#[test]
fn seven_commands_have_distinct_payloads_and_no_storage_or_credential_overrides() -> Result<()> {
    for action in ["setup", "onboard"] {
        request(&json!({"action":action, "id":"alice", "kind":"user", "subject":"alice-subject"}))?;
    }
    for action in [
        "disable",
        "enable",
        "administrator_add",
        "administrator_remove",
    ] {
        request(&json!({"action":action, "id":"alice"}))?;
    }
    request(
        &json!({"action":"register_metastore", "id":"accounts", "operation_id":Uuid::now_v7()}),
    )?;
    let bad = request(&json!({"action":"disable", "id":"alice", "operator":"untrusted"}));
    assert!(bad.is_err());
    let mut raw = serde_json::to_value(request(&json!({"action":"disable","id":"alice"}))?)?;
    raw["registry_bucket"] = json!("s3://foreign");
    assert!(read_request(serde_json::to_vec(&raw)?.as_slice()).is_err());
    assert!(read_request(vec![b' '; MAX_INPUT + 1].as_slice()).is_err());
    Ok(())
}

#[test]
fn diagnostics_never_print_request_values_or_provider_details() {
    let error = request(&json!({"action":"sensitive-value"})).err();
    assert!(error.is_some_and(|message| !message.to_string().contains("sensitive-value")));
    let ambiguous = failure(&CatalogError::AmbiguousAuthorityOutcome {
        message: "sensitive-value".into(),
    })
    .to_string();
    assert!(!ambiguous.contains("sensitive-value"));
    assert!(ambiguous.contains("same request and key"));
}

#[test]
fn tenant_binding_and_independent_bucket_are_checked_before_opening_storage() -> Result<()> {
    let request = request(&json!({"action":"disable","id":"alice"}))?;
    let registry = |issuer, claim, registry, binding| {
        checked_registry(&request, issuer, claim, "s3://data", registry, binding)
    };
    assert_eq!(
        registry("https://issuer", "sub", Some("s3://registry"), None)?,
        "s3://registry"
    );
    assert!(registry("https://issuer", "sub", None, None).is_err());
    for alias in ["data", "s3://data/", "s3a://data", "data/prefix"] {
        assert!(registry("https://issuer", "sub", Some(alias), None).is_err());
    }
    let mut binding = catalog();
    assert_eq!(
        registry("https://issuer", "sub", None, Some(&binding))?,
        "s3://registry"
    );
    assert!(registry("other", "sub", None, Some(&binding)).is_err());
    assert!(registry("https://issuer", "email", None, Some(&binding)).is_err());
    assert!(registry("https://issuer", "sub", Some("another"), Some(&binding)).is_err());
    binding.tenant_id = "other".into();
    assert!(
        checked_registry(
            &request,
            "https://issuer",
            "sub",
            "data",
            None,
            Some(&binding)
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn registration_requires_the_exact_metastore_allocation() -> Result<()> {
    let mut binding = catalog();
    let request = request(&json!({
        "action":"register_metastore", "id":"accounts", "operation_id": binding.operation_id
    }))?;
    let validate = |catalog| {
        checked_registry(
            &request,
            "https://issuer",
            "sub",
            "data",
            Some("s3://registry"),
            catalog,
        )
        .map(|_| ())
    };
    assert!(validate(None).is_err());
    validate(Some(&binding))?;
    binding.workspace_id = "other".into();
    assert!(
        checked_registry(
            &request,
            "https://issuer",
            "sub",
            "data",
            None,
            Some(&binding)
        )
        .is_err()
    );
    binding.workspace_id = "accounts".into();
    binding.operation_id = Uuid::now_v7();
    assert!(
        checked_registry(
            &request,
            "https://issuer",
            "sub",
            "data",
            None,
            Some(&binding)
        )
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn extra_flags_cannot_override_operator_or_tenant() {
    let result = run(
        ["--config", "request.json", "--operator", "sensitive-value"]
            .into_iter()
            .map(str::to_string),
    )
    .await;
    assert!(result.is_err_and(|error| !error.to_string().contains("sensitive-value")));
}

#[tokio::test]
async fn setup_envelope_and_replay_report_the_selected_revision_without_credentials() -> Result<()>
{
    use arco_core::storage::{MemoryBackend, StorageBackend};
    use std::sync::Arc;

    let setup = request(&json!({
        "action":"setup", "id":"alice", "kind":"user", "subject":"private-claim-value"
    }))?;
    let registry: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    let data: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
    for replayed in [false, true] {
        let outcome = Box::pin(execute(
            Arc::clone(&registry),
            Arc::clone(&data),
            "data",
            &setup,
        ))
        .await?;
        assert_eq!(outcome.revision, 1);
        assert_eq!(outcome.setup_key, setup.key);
        assert_eq!(outcome.key, setup.key);
        assert_eq!(outcome.replayed, replayed);
        let json = serde_json::to_string(&outcome)?;
        assert!(!json.contains("private-claim-value"));
        assert!(!json.contains("https://issuer"));
    }
    Ok(())
}

#[test]
fn progress_uses_the_original_disable_revision_and_the_tenant_registry() -> Result<()> {
    let step = request(&json!({"action":"advance_disable", "id":"alice", "revision":42}))?;
    assert!(matches!(
        &step.command,
        IdentityCommand::AdvanceDisable { id, revision: 42 } if id == "alice"
    ));
    assert_eq!(
        checked_registry(
            &step,
            "https://issuer",
            "sub",
            "data",
            Some("registry"),
            None
        )?,
        "registry"
    );
    for command in [
        json!({"action":"advance_disable", "id":"alice"}),
        json!({"action":"advance_disable", "id":"alice", "revision":42, "cursor":"other"}),
    ] {
        assert!(request(&command).is_err());
    }
    Ok(())
}
