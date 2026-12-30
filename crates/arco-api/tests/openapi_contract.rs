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
fn backfill_preview_settings_and_counts_span_u32() -> Result<()> {
    let spec = serde_json::to_value(arco_api::openapi::openapi())?;
    let schemas = &spec["components"]["schemas"];
    for (schema, property, nullable) in [
        ("PreviewBackfillRequest", "chunkSize", true),
        ("PreviewBackfillRequest", "maxConcurrentRuns", true),
        ("PreviewBackfillResponse", "chunkSize", false),
        ("PreviewBackfillResponse", "maxConcurrentRuns", false),
        ("PreviewBackfillResponse", "totalPartitions", false),
        ("PreviewBackfillResponse", "totalChunks", false),
        ("PreviewBackfillResponse", "totalRuns", false),
    ] {
        let field = &schemas[schema]["properties"][property];
        let expected_type = if nullable {
            serde_json::json!(["integer", "null"])
        } else {
            serde_json::json!("integer")
        };
        anyhow::ensure!(
            field["type"] == expected_type
                && field["format"] == "int64"
                && field["minimum"] == 0
                && field["maximum"] == u64::from(u32::MAX),
            "{schema}.{property} must span 0..=u32::MAX: {field}"
        );
    }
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

#[test]
fn task_log_contract_documents_framing_auth_and_errors() -> Result<()> {
    let spec = serde_json::to_value(arco_api::openapi::openapi())?;
    let post = &spec["paths"]["/api/v1/tasks/{task_id}/logs"]["post"];
    anyhow::ensure!(post["security"] == serde_json::json!([{"taskAuth": []}]));
    anyhow::ensure!(
        post["requestBody"]["content"]["application/octet-stream"]["schema"]["format"] == "binary"
    );
    let parameters = post["parameters"].as_array().context("query parameters")?;
    for name in ["attempt", "attemptId"] {
        anyhow::ensure!(
            parameters
                .iter()
                .any(|p| p["name"] == name && p["in"] == "query")
        );
    }
    for code in ["400", "401", "404", "409", "410", "413", "500", "503"] {
        let schema = if code == "500" {
            "ApiErrorBody"
        } else {
            "CallbackErrorResponse"
        };
        anyhow::ensure!(
            post["responses"][code]["content"]["application/json"]["schema"]["$ref"]
                == format!("#/components/schemas/{schema}"),
            "response {code}"
        );
    }
    Ok(())
}

#[test]
fn workspace_log_upload_contract_is_retired() -> Result<()> {
    let spec = serde_json::to_value(arco_api::openapi::openapi())?;
    let path = &spec["paths"]["/api/v1/workspaces/{workspace_id}/runs/{run_id}/logs"];
    let post = &path["post"];
    anyhow::ensure!(post["deprecated"] == true);
    anyhow::ensure!(post.get("requestBody").is_none());
    anyhow::ensure!(
        spec["components"]["schemas"]
            .get("RunLogsRequest")
            .is_none()
    );
    anyhow::ensure!(post["responses"].get("200").is_none());
    for code in ["401", "404", "410"] {
        anyhow::ensure!(
            post["responses"][code]["content"]["application/json"]["schema"]["$ref"]
                == "#/components/schemas/ApiErrorBody",
            "response {code}"
        );
    }
    anyhow::ensure!(path["get"]["responses"]["200"]["content"]["text/plain"].is_object());
    Ok(())
}

#[test]
fn task_upload_contracts_document_one_indexed_attempts() -> Result<()> {
    let spec = serde_json::to_value(arco_api::openapi::openapi())?;
    for (route, method) in [("logs", "post"), ("output", "put")] {
        let parameters =
            spec["paths"][format!("/api/v1/tasks/{{task_id}}/{route}")][method]["parameters"]
                .as_array()
                .context("query parameters")?;
        let attempt = parameters
            .iter()
            .find(|p| p["name"] == "attempt" && p["in"] == "query")
            .context("attempt query parameter")?;
        anyhow::ensure!(
            attempt["schema"]["minimum"] == 1,
            "{route} attempt must start at 1"
        );
    }
    Ok(())
}
