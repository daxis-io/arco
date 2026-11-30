use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use arco_catalog::managed_delta::TABLE_COLUMNS;
use arco_flow::orchestration::worker_pull::{
    ClaimGrant, ClaimReply, NativeDeltaReceipt, NativeDeltaStage,
};
use arco_worker_contract::{
    HeartbeatRequest, HeartbeatResponse, TaskStartedRequest, TaskStartedResponse,
};
use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use reqwest::{Client, Response, StatusCode, Url, redirect::Policy};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{required_env, write_parquet_batch};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(12);

/// Claims and runs one managed Delta pilot task.
pub async fn run(request_id: &str) -> Result<Value> {
    let origin = Url::parse(&required_env("ARCO_FLOW_API_URL")?)
        .map_err(|_| anyhow!("ARCO_FLOW_API_URL must be an HTTP origin"))?;
    ensure!(
        matches!(origin.scheme(), "http" | "https")
            && origin.host_str().is_some()
            && origin.path() == "/"
            && origin.username().is_empty()
            && origin.password().is_none()
            && origin.query().is_none()
            && origin.fragment().is_none(),
        "ARCO_FLOW_API_URL must be an HTTP origin"
    );
    let tenant = required_env("ARCO_FLOW_TENANT_ID")?;
    let workspace = required_env("ARCO_FLOW_WORKSPACE_ID")?;
    let worker_id = required_env("ARCO_FLOW_WORKER_ID")?;
    let session = required_env("ARCO_FLOW_WORKER_PULL_SESSION_TOKEN")?;
    let client = Client::builder()
        .redirect(Policy::none())
        .timeout(REQUEST_TIMEOUT)
        .build()
        .context("build pull worker HTTP client")?;
    let tasks = origin.join("/worker-pull/api/v1/tasks/")?;
    let reply: ClaimReply = decode(
        "claim",
        post(
            &client,
            tasks.join("claim")?,
            &session,
            &json!({ "requestId": request_id }),
            "claim",
        )
        .await?,
    )
    .await?;
    let ClaimReply::Granted { grant } = reply else {
        return Ok(serde_json::to_value(reply)?);
    };

    let envelope = &grant.envelope;
    ensure!(
        envelope.tenant_id == tenant && envelope.workspace_id == workspace,
        "claim does not match the configured workspace"
    );
    let callback = Url::parse(&envelope.callback_base_url)
        .map_err(|_| anyhow!("claim callback URL is invalid"))?;
    ensure!(
        callback == origin.join("/worker-pull")?,
        "claim callback URL does not match the configured Arco API"
    );
    let mut task = tasks;
    task.path_segments_mut()
        .map_err(|()| anyhow!("invalid Arco task URL"))?
        .pop_if_empty()
        .push(&envelope.task_id)
        .push("");
    let receipt = publish(&client, &task, *grant, worker_id).await?;
    Ok(json!({ "status": "published", "receipt": receipt }))
}

async fn publish(
    client: &Client,
    task: &Url,
    grant: ClaimGrant,
    worker_id: String,
) -> Result<NativeDeltaReceipt> {
    let ClaimGrant {
        generation,
        envelope,
        ..
    } = grant;
    let token = &envelope.task_token;
    let identity = TaskStartedRequest {
        attempt: envelope.attempt,
        attempt_id: envelope.attempt_id.clone(),
        worker_id,
        traceparent: envelope.traceparent,
        started_at: None,
    };
    let started: TaskStartedResponse = decode(
        "started",
        post(client, task.join("started")?, token, &identity, "started").await?,
    )
    .await?;
    ensure!(started.acknowledged, "Arco did not acknowledge the start");

    let parquet = managed_delta_parquet()?;
    let digest = format!("{:x}", Sha256::digest(&parquet));
    let heartbeat = HeartbeatRequest {
        attempt: identity.attempt,
        attempt_id: identity.attempt_id.clone(),
        worker_id: identity.worker_id.clone(),
        traceparent: identity.traceparent.clone(),
        heartbeat_at: None,
        progress_pct: None,
        message: None,
    };
    let heartbeat: HeartbeatResponse = decode(
        "heartbeat",
        post(
            client,
            task.join("heartbeat")?,
            token,
            &heartbeat,
            "heartbeat",
        )
        .await?,
    )
    .await?;
    ensure!(
        heartbeat.acknowledged && !heartbeat.should_cancel,
        "Arco did not renew the execution claim"
    );

    let stage_reply = post(
        client,
        task.join("delta/stage")?,
        token,
        &StageRequest {
            identity: &identity,
            data_base64: STANDARD.encode(&parquet),
        },
        "Delta stage",
    )
    .await?;
    // A selected intent can reject restaging. The commit endpoint accepts only the exact
    // staged digest under this claim and can return its existing receipt.
    if stage_reply.status() != StatusCode::CONFLICT {
        let stage: NativeDeltaStage = decode("Delta stage", stage_reply).await?;
        ensure!(
            stage.sha256 == digest && stage.byte_size == parquet.len() as u64,
            "Arco returned a different staged file"
        );
    }
    let receipt: NativeDeltaReceipt = decode(
        "Delta commit",
        post(
            client,
            task.join("delta/commit")?,
            token,
            &CommitRequest {
                identity: &identity,
                staged_sha256: &digest,
            },
            "Delta commit",
        )
        .await?,
    )
    .await?;
    // Native publication selects the Flow completion and releases the permit.
    ensure!(
        receipt.generation == generation
            && receipt.run_id == envelope.run_id
            && receipt.task_key == envelope.task_key
            && receipt.attempt == identity.attempt
            && receipt.attempt_id == identity.attempt_id
            && receipt.stage.sha256 == digest
            && receipt.stage.byte_size == parquet.len() as u64,
        "Arco returned a publication receipt for different work"
    );
    Ok(receipt)
}

fn managed_delta_parquet() -> Result<Vec<u8>> {
    let schema = Arc::new(Schema::new(
        TABLE_COLUMNS
            .into_iter()
            .map(|name| Field::new(name, DataType::Int64, false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![100, 200, 300])),
        ],
    )?;
    write_parquet_batch(&batch)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StageRequest<'a> {
    #[serde(flatten)]
    identity: &'a TaskStartedRequest,
    data_base64: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CommitRequest<'a> {
    #[serde(flatten)]
    identity: &'a TaskStartedRequest,
    staged_sha256: &'a str,
}

async fn post(
    client: &Client,
    url: Url,
    token: &str,
    body: &(impl Serialize + Sync),
    operation: &str,
) -> Result<Response> {
    client
        .post(url)
        .bearer_auth(token)
        .json(body)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .with_context(|| format!("{operation} request failed"))
}

async fn decode<T: DeserializeOwned>(operation: &str, response: Response) -> Result<T> {
    let status = response.status();
    ensure!(
        status == StatusCode::OK,
        "{operation} returned HTTP {status}"
    );
    response
        .json()
        .await
        .map_err(|_| anyhow!("{operation} response could not be read as expected JSON"))
}
