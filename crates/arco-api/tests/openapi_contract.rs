//! `OpenAPI` contract tests.
//!
//! Ensures the checked-in `OpenAPI` spec matches the implementation.

use anyhow::{Context, Result};

/// If this test fails, regenerate `crates/arco-api/openapi.json` with:
/// `cargo run -p arco-api --bin gen_openapi > crates/arco-api/openapi.json`
#[test]
fn contract_openapi_matches_implementation() -> Result<()> {
    let generated = arco_api::openapi::openapi_json().context("generate OpenAPI JSON")?;
    let generated: serde_json::Value =
        serde_json::from_str(&generated).context("parse generated OpenAPI JSON")?;

    let checked_in: serde_json::Value = serde_json::from_str(include_str!("../openapi.json"))
        .context("parse checked-in OpenAPI JSON")?;

    anyhow::ensure!(
        generated == checked_in,
        "OpenAPI spec mismatch: regenerate `crates/arco-api/openapi.json`"
    );

    Ok(())
}

#[test]
fn event_stream_contract_uses_native_camel_case() -> Result<()> {
    let spec = serde_json::to_value(arco_api::openapi::openapi())?;
    let path = "/paths/~1api~1v1~1event-streams~1{streamId}~1events";
    anyhow::ensure!(spec.pointer(&format!("{path}/post")).is_some());
    anyhow::ensure!(spec.pointer(&format!("{path}/get")).is_some());
    anyhow::ensure!(spec.pointer(&format!("{path}~1batch/post")).is_some());
    anyhow::ensure!(
        spec.pointer("/components/schemas/BatchEventResult/oneOf/1/properties/sourceEventId")
            .is_some()
    );
    for (schema, property) in [
        ("StreamEvent", "sourceEventId"),
        ("StreamReceipt", "commitVersion"),
        ("StreamPage", "publishedVersion"),
        ("StreamRow", "workspaceId"),
        ("StreamErrorBody", "code"),
        ("BatchAppendRequest", "events"),
        ("BatchAppendResponse", "results"),
    ] {
        anyhow::ensure!(
            spec.pointer(&format!(
                "/components/schemas/{schema}/properties/{property}"
            ))
            .is_some(),
            "missing {schema}.{property}"
        );
    }
    Ok(())
}

#[test]
fn asset_output_default_and_task_requirement_are_documented() -> Result<()> {
    let spec = serde_json::to_value(arco_api::openapi::openapi())?;
    let output = &spec["components"]["schemas"]["AssetEntry"]["properties"]["publishesOutput"];
    anyhow::ensure!(output["default"] == true);
    anyhow::ensure!(
        output["description"]
            .as_str()
            .is_some_and(|value| value.contains("only to manual runs and reruns"))
    );
    let task = &spec["components"]["schemas"]["TaskSummary"];
    anyhow::ensure!(task["properties"]["requiresVisibleOutput"]["type"] == "boolean");
    anyhow::ensure!(
        task["required"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item == "requiresVisibleOutput"))
    );
    Ok(())
}
