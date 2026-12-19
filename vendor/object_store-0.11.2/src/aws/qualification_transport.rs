// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! One conditional object PUT fault in an isolated qualification process.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

use bytes::Bytes;
use percent_encoding::utf8_percent_encode;
use reqwest::header::{HeaderValue, AUTHORIZATION, ETAG, IF_MATCH, IF_NONE_MATCH};
use reqwest::{Client, Method, Request, Response, Url};

use super::STRICT_PATH_ENCODE_SET;
use crate::client::retry::Error;
use crate::path::Path;
use crate::util::hex_digest;
use crate::PutPayload;

/// Install in the isolated qualification actor before it constructs its clients.
pub static QUALIFICATION_PUT_FAULT: OnceLock<QualificationPutFault> = OnceLock::new();

/// Select a single signed, path-style conditional PUT by URL, precondition and body.
pub struct QualificationPutFault {
    url: Url,
    if_match: HeaderValue,
    body: Bytes,
    forward: bool,
    require_exact_request: bool,
    started: AtomicBool,
    receipt: OnceLock<QualificationPutReceipt>,
}

impl std::fmt::Debug for QualificationPutFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QualificationPutFault")
            .finish_non_exhaustive()
    }
}

/// Bounded observations from the original reqwest client for the selected PUT.
#[derive(Debug)]
pub struct QualificationPutReceipt {
    /// Where the qualification delegate injected its transport error.
    pub cut: &'static str,
    /// Whether the delegate injected the transport error.
    pub injected: bool,
    /// Presence of the SDK's Authorization header on the matched request.
    pub sdk_authorization_present: bool,
    /// Presence of If-None-Match on the matched request.
    pub if_none_match_present: bool,
    /// SHA-256 of the matched If-Match value.
    pub precondition_etag_sha256: String,
    /// SHA-256 of the matched PUT body.
    pub request_sha256: String,
    /// Whether the delegate was invoked.
    pub forwarded: bool,
    /// The upstream HTTP status when forwarded.
    pub upstream_status: Option<u16>,
    /// SHA-256 of the upstream ETag, when present and bounded.
    pub upstream_etag_sha256: Option<String>,
    /// SHA-256 of the upstream VersionId, when present and bounded.
    pub upstream_version_id_sha256: Option<String>,
}

impl QualificationPutFault {
    /// Bind the fault to a configured endpoint and a path including the bucket.
    pub fn new(
        endpoint: &Url,
        path: &Path,
        if_match: HeaderValue,
        body: Bytes,
        forward: bool,
    ) -> Self {
        let encoded = utf8_percent_encode(path.as_ref(), &STRICT_PATH_ENCODE_SET);
        let url = endpoint
            .join(&format!("/{encoded}"))
            .expect("qualification object URL");
        Self {
            url,
            if_match,
            body,
            forward,
            require_exact_request: false,
            started: AtomicBool::new(false),
            receipt: OnceLock::new(),
        }
    }

    /// Allow If-Match only on the exact selected request in a staged actor.
    pub fn require_exact_request(mut self, required: bool) -> Self {
        self.require_exact_request = required;
        self
    }

    /// Read the receipt after the delegate has returned its injected error.
    pub fn receipt(&self) -> Option<&QualificationPutReceipt> {
        self.receipt.get()
    }

    pub(crate) fn matches(&self, request: &Request, payload: Option<&PutPayload>) -> bool {
        let matches = request.method() == Method::PUT
            && request.url() == &self.url
            && request
                .headers()
                .get_all(IF_MATCH)
                .iter()
                .eq([&self.if_match])
            && !request.headers().contains_key(IF_NONE_MATCH)
            && payload.is_some_and(|payload| {
                payload.content_length() == self.body.len()
                    && payload
                        .iter()
                        .flat_map(|chunk| chunk.iter())
                        .eq(self.body.iter())
            });
        if self.require_exact_request
            && request.method() == Method::PUT
            && (request.url().path() == self.url.path() || request.headers().contains_key(IF_MATCH))
        {
            assert!(
                matches,
                "selected qualification PUT differs from the admitted request"
            );
        }
        matches
    }

    pub(crate) async fn execute(
        &self,
        client: &Client,
        request: Request,
    ) -> Result<reqwest::Result<Response>, Error> {
        // An unexpected second dispatch may not forward another conditional write.
        if self.started.swap(true, Ordering::Relaxed) {
            return Err(Error::QualificationTransport);
        }
        let sdk_authorization_present = request.headers().contains_key(AUTHORIZATION);
        assert!(
            sdk_authorization_present,
            "matched qualification PUT must carry SDK signing metadata"
        );
        let if_none_match_present = request.headers().contains_key(IF_NONE_MATCH);
        let upstream = if self.forward {
            match client.execute(request).await {
                Ok(response) => Some(response),
                Err(error) => return Ok(Err(error)),
            }
        } else {
            None
        };
        let digest = |name| {
            let value = upstream.as_ref()?.headers().get(name)?.as_bytes();
            (1..=1024).contains(&value.len()).then(|| hex_digest(value))
        };
        self.receipt
            .set(QualificationPutReceipt {
                cut: if upstream.is_some() {
                    "client_transport_error_injected_after_upstream_http_response_before_adapter_success"
                } else {
                    "client_transport_error_injected_before_dispatch"
                },
                injected: true,
                sdk_authorization_present,
                if_none_match_present,
                precondition_etag_sha256: hex_digest(self.if_match.as_bytes()),
                request_sha256: hex_digest(&self.body),
                forwarded: self.forward,
                upstream_status: upstream.as_ref().map(|response| response.status().as_u16()),
                upstream_etag_sha256: digest(ETAG.as_str()),
                upstream_version_id_sha256: digest("x-amz-version-id"),
            })
            .expect("only the selected attempt may retain a receipt");
        Err(Error::QualificationTransport)
    }
}
