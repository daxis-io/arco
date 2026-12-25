#!/usr/bin/env python3
"""External DataFusion proof over Arco's bounded governed Delta preview HTTP contract.

This script runs outside Arco and rejects ambient storage credential environment variables:
1. Resolves a fully qualified Arco-managed Delta table (`catalog.schema.table`) via
   admitted discovery (`GET .../extensions/tables`).
2. Prepares an explicit finalized Delta version via
   `POST .../extensions/delta-preview/{table_id}/prepare` and verifies `input_identity`.
3. Serves the delta-rs ObjectStore's list, head and range requests through the
   verified manifest and bounded Arco `/objects` calls.
4. Handles preparation expiration (`409 delta_preview_preparation_missing_or_expired`)
   by renewing at most once for the same pin and rejecting any `input_identity` change.
5. Runs SQL with the delta-rs TableProvider and releases query results only after
   execution succeeds. The Rust reader receives only the ObjectStore replies it requests.

The loopback proof uses synthetic storage and a bounded Delta preview pin.
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Callable, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlparse
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import UUID


DEFAULT_UC_PREFIX = "/api/2.1/unity-catalog"
MAX_DELTA_VERSION = 15
MAX_DATA_FILES = 32
MAX_OBJECT_BYTES = 8 * 1024 * 1024
MAX_RANGE_BYTES = 1024 * 1024
MAX_HTTP_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_PREPARATION_RENEWALS = 1
PREPARATION_EXPIRED_MESSAGE = "delta_preview_preparation_missing_or_expired"

DATA_PATH = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\.parquet")
SHA256_HEX = re.compile(r"[0-9a-f]{64}")
IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,127}")
SQL_ALIAS = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")

FORBIDDEN_ENV_EXACT = frozenset(
    {
        "GOOGLE_APPLICATION_CREDENTIALS",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
    }
)
FORBIDDEN_ENV_PREFIXES = ("AWS_", "S3_", "AZURE_STORAGE_", "R2_", "CLOUDFLARE_", "CF_")


class ProofError(RuntimeError):
    """Typed fail-closed error for the external DataFusion proof."""

    code = "proof_error"

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        owner_message: str | None = None,
    ) -> None:
        super().__init__(message)
        self.http_status = http_status
        self.owner_message = owner_message

    def to_dict(self) -> dict[str, Any]:
        error: dict[str, Any] = {"code": self.code, "message": str(self)}
        if self.http_status is not None:
            error["http_status"] = self.http_status
        if self.owner_message is not None:
            error["owner_message"] = self.owner_message
        return {"error": error}


class AmbientCredentialError(ProofError):
    code = "ambient_storage_credentials_present"


class TableNotVisibleError(ProofError):
    code = "table_not_visible"


class AuthorizationDeniedError(ProofError):
    code = "authorization_denied"


class PinConflictError(ProofError):
    code = "pin_conflict"


class RenewalLimitExceededError(ProofError):
    code = "renewal_limit_exceeded"


class IdentityChangedOnRenewalError(ProofError):
    code = "identity_changed_on_renewal"


class IntegrityVerificationError(ProofError):
    code = "integrity_verification_failed"


class TransportError(ProofError):
    code = "transport_error"


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args: Any, **_kwargs: Any) -> None:
        return None


def canonical_digest(value: Any) -> str:
    """Arco canonical JSON SHA-256 digest matching read_native_delta_snapshot.py."""
    encoded = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def is_exact_int(value: Any) -> bool:
    return type(value) is int


def is_sha256_hex(value: Any) -> bool:
    return isinstance(value, str) and SHA256_HEX.fullmatch(value) is not None


def is_canonical_uuid(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(UUID(value)) == value
    except ValueError:
        return False


def ensure_no_ambient_storage_credentials(
    env: Mapping[str, str] | None = None,
) -> None:
    """Fail closed if any ambient cloud-storage credentials or proxies are set."""
    source = os.environ if env is None else env
    offending = sorted(
        key
        for key in source
        if (upper := key.upper()) in FORBIDDEN_ENV_EXACT
        or upper.startswith(FORBIDDEN_ENV_PREFIXES)
    )
    if offending:
        raise AmbientCredentialError(
            "external engine must not run with ambient storage or proxy env vars: "
            + ", ".join(offending)
        )


def parse_full_table_name(full_name: str) -> tuple[str, str, str]:
    parts = full_name.split(".")
    if len(parts) != 3 or not all(IDENTIFIER.fullmatch(part) for part in parts):
        raise ProofError(
            f"table must be a fully qualified catalog.schema.table name: {full_name!r}"
        )
    return parts[0], parts[1], parts[2]


def validate_sql_query(sql: str) -> str:
    stripped = sql.strip()
    if stripped.endswith(";"):
        stripped = stripped[:-1].strip()
    if not stripped or ";" in stripped:
        raise ProofError("SQL query must be a single statement without embedded semicolons")
    first_word = stripped.split(None, 1)[0].upper()
    if first_word not in {"SELECT", "WITH"}:
        raise ProofError("SQL query must be a read-only SELECT or WITH statement")
    return stripped


def validate_table_alias(alias: str) -> str:
    if not SQL_ALIAS.fullmatch(alias):
        raise ProofError(f"invalid DataFusion table alias: {alias!r}")
    return alias


def validate_base_url(base_url: str) -> str:
    parsed = urlparse(base_url)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ProofError(f"invalid Arco base URL: {base_url!r}")
    return base_url.rstrip("/")


def normalize_uc_prefix(prefix: str) -> str:
    cleaned = "/" + prefix.strip("/")
    if cleaned == "/":
        return ""
    return cleaned


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes


class ArcoHttpTransport:
    """Bounded, no-proxy, no-redirect JSON HTTP transport for Arco."""

    def __init__(
        self,
        base_url: str,
        uc_prefix: str,
        token: str,
        *,
        timeout_seconds: float = 15.0,
    ) -> None:
        if not token or any(ch in token for ch in ("\r", "\n")):
            raise ProofError("bearer token must be a non-empty single-line value")
        self.base_url = validate_base_url(base_url)
        self.uc_prefix = normalize_uc_prefix(uc_prefix)
        self._token = token
        self.timeout_seconds = timeout_seconds
        self._opener = build_opener(ProxyHandler({}), _NoRedirect())

    def request_json(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, str], dict[str, Any]]:
        url = f"{self.base_url}{self.uc_prefix}{path}"
        headers = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/json",
        }
        data: bytes | None = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        req = Request(url, data=data, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self.timeout_seconds) as resp:
                status = resp.status
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                body = resp.read(MAX_HTTP_RESPONSE_BYTES + 1)
        except HTTPError as err:
            try:
                status = err.code
                resp_headers = {k.lower(): v for k, v in err.headers.items()}
                body = err.read(MAX_HTTP_RESPONSE_BYTES + 1)
            finally:
                err.close()
        except (URLError, TimeoutError, OSError) as err:
            raise TransportError(f"{method} {path} transport failure: {err}") from None

        if len(body) > MAX_HTTP_RESPONSE_BYTES:
            raise TransportError(
                f"{method} {path} exceeded bounded response limit ({MAX_HTTP_RESPONSE_BYTES} bytes)",
                http_status=status,
            )
        try:
            decoded = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise TransportError(
                f"{method} {path} returned non-JSON body", http_status=status
            ) from None
        if not isinstance(decoded, dict):
            raise TransportError(
                f"{method} {path} returned non-object JSON body", http_status=status
            )
        return status, resp_headers, decoded


def _extract_owner_error(body: Mapping[str, Any]) -> tuple[str | None, str | None]:
    error = body.get("error")
    if isinstance(error, Mapping):
        code = error.get("error_code")
        message = error.get("message")
        return (
            code if isinstance(code, str) else None,
            message if isinstance(message, str) else None,
        )
    return None, None


def _require_no_store(headers: Mapping[str, str], operation: str) -> None:
    cache_control = headers.get("cache-control", "")
    directives = {part.strip().lower() for part in cache_control.split(",") if part.strip()}
    if "no-store" not in directives:
        raise IntegrityVerificationError(
            f"{operation} response missing Cache-Control: no-store"
        )


def _raise_for_error_status(
    status: int, body: Mapping[str, Any], operation: str
) -> None:
    _, owner_message = _extract_owner_error(body)
    if status in (401, 403):
        raise AuthorizationDeniedError(
            f"{operation} denied by Arco (HTTP {status})",
            http_status=status,
            owner_message=owner_message,
        )
    if status == 409:
        raise PinConflictError(
            f"{operation} conflicted with pinned state (HTTP 409)",
            http_status=status,
            owner_message=owner_message,
        )
    raise TransportError(
        f"{operation} failed with HTTP {status}",
        http_status=status,
        owner_message=owner_message,
    )


def verify_input_identity(
    identity: Any,
    *,
    expected_table_id: str,
    expected_delta_version: int,
    expected_tenant: str | None = None,
    expected_workspace: str | None = None,
) -> dict[str, Any]:
    if not isinstance(identity, dict):
        raise IntegrityVerificationError("input_identity must be a JSON object")
    if identity.get("format") != "delta" or identity.get("bundle_version") != 1:
        raise IntegrityVerificationError("input_identity format/bundle_version mismatch")
    if identity.get("table_id") != expected_table_id:
        raise IntegrityVerificationError("input_identity table_id mismatch")
    version = identity.get("delta_version")
    if not is_exact_int(version) or version != expected_delta_version or not 0 <= version <= MAX_DELTA_VERSION:
        raise IntegrityVerificationError("input_identity delta_version mismatch")
    if expected_tenant is not None and identity.get("tenant") != expected_tenant:
        raise IntegrityVerificationError("input_identity tenant mismatch")
    if expected_workspace is not None and identity.get("workspace") != expected_workspace:
        raise IntegrityVerificationError("input_identity workspace mismatch")
    byte_size = identity.get("byte_size")
    if not is_exact_int(byte_size) or not 0 < byte_size <= MAX_OBJECT_BYTES:
        raise IntegrityVerificationError("input_identity byte_size out of bounds")
    for field_name in ("snapshot_id", "manifest_sha256", "table_fingerprint"):
        if not is_sha256_hex(identity.get(field_name)):
            raise IntegrityVerificationError(f"input_identity {field_name} must be lowercase SHA-256")
    delta_table_id = identity.get("delta_table_id")
    if not isinstance(delta_table_id, str) or not delta_table_id.strip():
        raise IntegrityVerificationError("input_identity delta_table_id is missing")
    without_snapshot = {k: v for k, v in identity.items() if k != "snapshot_id"}
    if canonical_digest(without_snapshot) != identity["snapshot_id"]:
        raise IntegrityVerificationError("input_identity snapshot_id digest mismatch")
    return identity


def verify_manifest(
    objects: Any,
    pinned_identity: Mapping[str, Any],
    delta_version: int,
) -> tuple[list[dict[str, Any]], set[str]]:
    if not isinstance(objects, list):
        raise IntegrityVerificationError("manifest objects must be a JSON array")
    logs = {f"_delta_log/{number:020}.json" for number in range(delta_version + 1)}
    if not len(logs) <= len(objects) <= len(logs) + MAX_DATA_FILES:
        raise IntegrityVerificationError("manifest object count out of supported bounds")
    seen_paths: set[str] = set()
    seen_lower: set[str] = set()
    normalized: list[dict[str, Any]] = []
    total_bytes = 0
    for entry in objects:
        if not isinstance(entry, dict) or set(entry.keys()) != {"path", "byte_size", "sha256"}:
            raise IntegrityVerificationError("manifest object entry has unexpected fields")
        path = entry["path"]
        byte_size = entry["byte_size"]
        digest = entry["sha256"]
        if not isinstance(path, str) or (path not in logs and DATA_PATH.fullmatch(path) is None):
            raise IntegrityVerificationError(f"manifest contains unsupported path: {path!r}")
        if path in seen_paths or path.lower() in seen_lower:
            raise IntegrityVerificationError(f"manifest contains duplicate path: {path!r}")
        if not is_exact_int(byte_size) or not 0 < byte_size <= MAX_OBJECT_BYTES:
            raise IntegrityVerificationError(f"manifest byte_size out of bounds for {path!r}")
        if not is_sha256_hex(digest):
            raise IntegrityVerificationError(f"manifest sha256 invalid for {path!r}")
        seen_paths.add(path)
        seen_lower.add(path.lower())
        total_bytes += byte_size
        normalized.append({"path": path, "byte_size": byte_size, "sha256": digest})
    if not logs <= seen_paths:
        raise IntegrityVerificationError("manifest is missing required Delta log files")
    if total_bytes != pinned_identity["byte_size"] or total_bytes > MAX_OBJECT_BYTES:
        raise IntegrityVerificationError("manifest total byte_size does not match input_identity")
    if canonical_digest(normalized) != pinned_identity["manifest_sha256"]:
        raise IntegrityVerificationError("manifest_sha256 does not match input_identity")
    return normalized, logs


def discover_delta_table(
    transport: ArcoHttpTransport,
    full_name: str,
    *,
    expected_table_id: str | None = None,
) -> str:
    catalog_name, schema_name, table_name = parse_full_table_name(full_name)
    query = urlencode({"catalog_name": catalog_name, "schema_name": schema_name})
    status, headers, body = transport.request_json("GET", f"/extensions/tables?{query}")
    if status != 200:
        _raise_for_error_status(status, body, "table discovery")
    _require_no_store(headers, "table discovery")
    tables = body.get("tables")
    if not isinstance(tables, list):
        raise IntegrityVerificationError("table discovery returned invalid tables array")
    matches = [
        entry
        for entry in tables
        if isinstance(entry, Mapping) and entry.get("name") == table_name
    ]
    if not matches:
        raise TableNotVisibleError(
            f"table {full_name!r} is not visible through admitted Arco discovery"
        )
    if len(matches) != 1:
        raise IntegrityVerificationError(f"ambiguous discovery entries for {full_name!r}")
    match = matches[0]
    if match.get("format") != "delta":
        raise IntegrityVerificationError(
            f"discovered table {full_name!r} format is {match.get('format')!r}, expected 'delta'"
        )
    table_id = match.get("table_id")
    if not is_canonical_uuid(table_id):
        raise IntegrityVerificationError("discovered table_id is not a canonical UUID")
    if expected_table_id is not None and table_id != expected_table_id:
        raise IntegrityVerificationError("discovered table_id does not match expected_table_id")
    return str(table_id)


class PinnedPreviewSession:
    """Manages one pinned #690 Delta preview preparation with at-most-once same-pin renewal."""

    def __init__(
        self,
        transport: ArcoHttpTransport,
        table_id: str,
        delta_version: int,
        *,
        expected_tenant: str | None = None,
        expected_workspace: str | None = None,
    ) -> None:
        if not is_exact_int(delta_version) or not 0 <= delta_version <= MAX_DELTA_VERSION:
            raise ProofError(f"delta_version must be an integer in 0..={MAX_DELTA_VERSION}")
        self.transport = transport
        self.table_id = table_id
        self.delta_version = delta_version
        self.expected_tenant = expected_tenant
        self.expected_workspace = expected_workspace
        self.renewal_count = 0
        self.preparation_ids: list[str] = []
        self.range_request_count = 0

        prep_id, identity = self._prepare_once()
        self.preparation_id = prep_id
        self.input_identity = identity
        self.snapshot_id: str = identity["snapshot_id"]
        self.preparation_ids.append(prep_id)

    def _prepare_once(self) -> tuple[str, dict[str, Any]]:
        status, headers, body = self.transport.request_json(
            "POST",
            f"/extensions/delta-preview/{self.table_id}/prepare",
            {"delta_version": self.delta_version},
        )
        if status != 200:
            _raise_for_error_status(status, body, "delta preview prepare")
        _require_no_store(headers, "delta preview prepare")
        prep_id = body.get("preparation_id")
        if not is_canonical_uuid(prep_id):
            raise IntegrityVerificationError("prepare returned invalid preparation_id")
        expires = body.get("expires_in_seconds")
        if not is_exact_int(expires) or expires <= 0:
            raise IntegrityVerificationError("prepare returned invalid expires_in_seconds")
        identity = verify_input_identity(
            body.get("input_identity"),
            expected_table_id=self.table_id,
            expected_delta_version=self.delta_version,
            expected_tenant=self.expected_tenant,
            expected_workspace=self.expected_workspace,
        )
        return str(prep_id), identity

    def _renew_same_pin(self) -> None:
        if self.renewal_count >= MAX_PREPARATION_RENEWALS:
            raise RenewalLimitExceededError(
                "preparation expired again after the single permitted renewal",
                http_status=409,
                owner_message=PREPARATION_EXPIRED_MESSAGE,
            )
        new_prep_id, new_identity = self._prepare_once()
        if new_identity != self.input_identity:
            raise IdentityChangedOnRenewalError(
                "renewed preparation returned a different input_identity for the pinned version"
            )
        if new_prep_id == self.preparation_id:
            raise IntegrityVerificationError(
                "renewed preparation reused the expired preparation_id"
            )
        self.renewal_count += 1
        self.preparation_id = new_prep_id
        self.preparation_ids.append(new_prep_id)

    def post_objects(self, action: dict[str, Any]) -> dict[str, Any]:
        operation = f"delta preview objects ({action.get('action', 'unknown')})"
        while True:
            payload = {
                "preparation_id": self.preparation_id,
                "delta_version": self.delta_version,
                "expected_snapshot_id": self.snapshot_id,
                "request": action,
            }
            status, headers, body = self.transport.request_json(
                "POST",
                f"/extensions/delta-preview/{self.table_id}/objects",
                payload,
            )
            if status == 200:
                _require_no_store(headers, operation)
                if body.get("input_identity") != self.input_identity:
                    raise IntegrityVerificationError(
                        f"{operation} returned a different input_identity than the pinned snapshot"
                    )
                return body
            _, owner_message = _extract_owner_error(body)
            if status == 409 and owner_message == PREPARATION_EXPIRED_MESSAGE:
                self._renew_same_pin()
                continue
            _raise_for_error_status(status, body, operation)

    def read_range(
        self, member: dict[str, Any], start: int, end: int
    ) -> tuple[bytes, str]:
        path = member["path"]
        reply = self.post_objects(
            {"action": "range", "path": path, "start": start, "end": end}
        )
        self.range_request_count += 1
        if reply.get("object") != member:
            raise IntegrityVerificationError(
                f"range response object metadata mismatched manifest for {path!r}"
            )
        if reply.get("range") != {"start": start, "end": end}:
            raise IntegrityVerificationError(
                f"range response offsets mismatched request for {path!r}"
            )
        version_sha = reply.get("object_version_sha256")
        if not is_sha256_hex(version_sha):
            raise IntegrityVerificationError(
                f"range response missing valid object_version_sha256 for {path!r}"
            )
        data_b64 = reply.get("data_base64")
        if not isinstance(data_b64, str):
            raise IntegrityVerificationError(
                f"range response missing data_base64 for {path!r}"
            )
        try:
            chunk = base64.b64decode(data_b64, validate=True)
        except ValueError:
            raise IntegrityVerificationError(
                f"range response contained invalid base64 for {path!r}"
            ) from None
        if len(chunk) != end - start:
            raise IntegrityVerificationError(
                f"range byte length mismatch for {path!r}: expected {end - start}, got {len(chunk)}"
            )
        return chunk, version_sha

    def fetch_verified_snapshot(
        self,
        *,
        chunk_bytes: int = MAX_RANGE_BYTES,
    ) -> tuple[list[dict[str, Any]], set[str], dict[str, bytes], dict[str, str]]:
        if not is_exact_int(chunk_bytes) or not 1 <= chunk_bytes <= MAX_RANGE_BYTES:
            raise ProofError(f"chunk_bytes must be an integer in 1..={MAX_RANGE_BYTES}")

        listed = self.post_objects({"action": "list"})
        manifest, logs = verify_manifest(
            listed.get("objects"), self.input_identity, self.delta_version
        )

        files: dict[str, bytes] = {}
        object_versions: dict[str, str] = {}
        total_fetched = 0

        for member in manifest:
            path = member["path"]
            expected_size = member["byte_size"]
            expected_sha = member["sha256"]
            assembled = bytearray()
            start = 0
            observed_version: str | None = None

            while start < expected_size:
                end = min(start + chunk_bytes, expected_size)
                chunk, version_sha = self.read_range(member, start, end)
                if observed_version is None:
                    observed_version = version_sha
                elif observed_version != version_sha:
                    raise IntegrityVerificationError(
                        f"object_version_sha256 changed across ranges for {path!r}"
                    )
                assembled.extend(chunk)
                start = end

            raw = bytes(assembled)
            if len(raw) != expected_size:
                raise IntegrityVerificationError(f"assembled size mismatch for {path!r}")
            if hashlib.sha256(raw).hexdigest() != expected_sha:
                raise IntegrityVerificationError(f"assembled SHA-256 mismatch for {path!r}")
            assert observed_version is not None
            files[path] = raw
            object_versions[path] = observed_version
            total_fetched += len(raw)

        if total_fetched != self.input_identity["byte_size"]:
            raise IntegrityVerificationError(
                "total fetched bytes did not match pinned input_identity byte_size"
            )
        return manifest, logs, files, object_versions


def execute_provider_query(
    provider_bin: Path,
    session: PinnedPreviewSession,
    manifest: list[dict[str, Any]],
    alias: str,
    sql: str,
    chunk_bytes: int,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Serve the Rust provider's read-only ObjectStore over private child pipes."""
    members = {entry["path"]: entry for entry in manifest}
    object_versions: dict[str, str] = {}
    log_files: set[str] = set()
    scan_files: set[str] = set()
    executing = False
    result: dict[str, Any] | None = None
    with subprocess.Popen(
        [str(provider_bin.resolve()), str(session.delta_version), alias, sql],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8",
    ) as child:
        try:
            assert child.stdin is not None and child.stdout is not None
            for line in child.stdout:
                request = json.loads(line)
                op = request["op"]
                path = request.get("path")
                member = members.get(path)
                if op == "list":
                    reply = session.post_objects({"action": "list"})["objects"]
                    if reply != manifest:
                        raise IntegrityVerificationError("object list changed after prepare")
                elif op == "head":
                    try:
                        reply = session.post_objects({"action": "head", "path": path})["objects"]
                    except TransportError as err:
                        if (member is not None or err.http_status != 404
                                or err.owner_message != "delta_read_object_not_in_snapshot"):
                            raise
                        reply = []
                    if reply != ([] if member is None else [member]):
                        raise IntegrityVerificationError("object head differs from pinned manifest")
                    reply = member
                elif op == "range":
                    start, end = request["start"], request["end"]
                    if member is None or not 0 <= start < end <= member["byte_size"]:
                        raise IntegrityVerificationError("provider range is outside the pinned object")
                    data = bytearray()
                    for offset in range(start, end, chunk_bytes):
                        chunk, validator = session.read_range(
                            member, offset, min(offset + chunk_bytes, end)
                        )
                        if object_versions.setdefault(path, validator) != validator:
                            raise IntegrityVerificationError("object validator changed across ranges")
                        data.extend(chunk)
                    if start == 0 and end == member["byte_size"]:
                        if hashlib.sha256(data).hexdigest() != member["sha256"]:
                            raise IntegrityVerificationError("full object digest mismatch")
                    if path.startswith("_delta_log/"):
                        log_files.add(path)
                    elif executing:
                        scan_files.add(path)
                    reply = base64.b64encode(data).decode("ascii")
                elif op == "execute":
                    executing = True
                    reply = None
                elif op == "result":
                    result = request["result"]
                    reply = None
                else:
                    raise ProofError(f"unsupported ObjectStore request: {op}")
                child.stdin.write(json.dumps(reply) + "\n")
                child.stdin.flush()
            if child.wait() != 0 or result is None:
                raise ProofError("delta-rs DataFusion provider process failed")
        finally:
            if child.poll() is None:
                child.kill()

    if (result["delta_version"] != session.delta_version
            or result["delta_table_id"] != session.input_identity["delta_table_id"]):
        raise IntegrityVerificationError("provider opened a different Delta identity")
    return {
        **result,
        "row_count": len(result["rows"]),
        "row_digest_sha256": canonical_digest(result["rows"]),
        "log_files_read": sorted(log_files),
        "scan_files_read": sorted(scan_files),
    }, object_versions


def run_governed_delta_datafusion_read(
    *,
    base_url: str,
    full_name: str,
    delta_version: int,
    token: str,
    sql: str,
    uc_prefix: str = DEFAULT_UC_PREFIX,
    table_alias: str | None = None,
    chunk_bytes: int = MAX_RANGE_BYTES,
    timeout_seconds: float = 15.0,
    expected_tenant: str | None = None,
    expected_workspace: str | None = None,
    expected_table_id: str | None = None,
    env: Mapping[str, str] | None = None,
    provider_bin: Path | None = None,
    query_executor: Callable[
        [Mapping[str, bytes], set[str], Mapping[str, Any], int, str, str],
        dict[str, Any],
    ] | None = None,
) -> dict[str, Any]:
    """End-to-end external DataFusion read against Arco's governed Delta preview API."""
    ensure_no_ambient_storage_credentials(env)
    _, _, unqualified_table = parse_full_table_name(full_name)
    alias = validate_table_alias(unqualified_table if table_alias is None else table_alias)
    validated_sql = validate_sql_query(sql)

    transport = ArcoHttpTransport(
        base_url, uc_prefix, token, timeout_seconds=timeout_seconds
    )
    table_id = discover_delta_table(
        transport, full_name, expected_table_id=expected_table_id
    )
    session = PinnedPreviewSession(
        transport,
        table_id,
        delta_version,
        expected_tenant=expected_tenant,
        expected_workspace=expected_workspace,
    )
    if provider_bin is not None:
        if not is_exact_int(chunk_bytes) or not 1 <= chunk_bytes <= MAX_RANGE_BYTES:
            raise ProofError(f"chunk_bytes must be an integer in 1..={MAX_RANGE_BYTES}")
        listed = session.post_objects({"action": "list"})
        manifest, _ = verify_manifest(listed.get("objects"), session.input_identity, delta_version)
        query_result, object_versions = execute_provider_query(
            provider_bin, session, manifest, alias, validated_sql, chunk_bytes
        )
    else:
        # Transport controls exercise the same pin and renewal contract without an engine.
        manifest, logs, files, object_versions = session.fetch_verified_snapshot(
            chunk_bytes=chunk_bytes
        )
        query_result = {} if query_executor is None else query_executor(
            files, logs, session.input_identity, delta_version, alias, validated_sql
        )
    return {
        "proof_mode": "external_datafusion_delta_read" if provider_bin else "transport_control",
        "full_name": full_name,
        "table_id": table_id,
        "table_alias": alias,
        "sql": validated_sql,
        "input_identity": session.input_identity,
        "preparation_ids": session.preparation_ids,
        "renewal_count": session.renewal_count,
        "range_request_count": session.range_request_count,
        "chunk_bytes": chunk_bytes,
        "manifest": manifest,
        "object_version_sha256s": object_versions,
        **query_result,
    }


def _read_token(token_file: Path) -> str:
    try:
        token = token_file.read_text(encoding="utf-8").strip()
    except OSError as err:
        raise ProofError(f"failed to read token file: {err}") from None
    if not token:
        raise ProofError("token file is empty")
    return token


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="External DataFusion reader over Arco's governed Delta preview contract."
    )
    parser.add_argument("--base-url", required=True, help="Arco HTTP origin (e.g. http://127.0.0.1:8080)")
    parser.add_argument(
        "--uc-prefix",
        default=DEFAULT_UC_PREFIX,
        help=f"Unity Catalog mount prefix (default: {DEFAULT_UC_PREFIX})",
    )
    parser.add_argument("--table", required=True, help="Fully qualified Delta table name (catalog.schema.table)")
    parser.add_argument("--delta-version", required=True, type=int, help="Explicit finalized Delta version (0..15)")
    parser.add_argument("--token-file", required=True, type=Path, help="Path to file containing the Arco Bearer JWT")
    parser.add_argument("--sql", required=True, help="Read-only deterministic SQL query to run in DataFusion")
    parser.add_argument("--table-alias", default=None, help="DataFusion table alias (defaults to table name)")
    parser.add_argument(
        "--chunk-bytes",
        type=int,
        default=MAX_RANGE_BYTES,
        help=f"Bounded range request span in bytes (1..{MAX_RANGE_BYTES})",
    )
    parser.add_argument("--timeout-seconds", type=float, default=15.0)
    parser.add_argument("--expected-tenant", default=None)
    parser.add_argument("--expected-workspace", default=None)
    parser.add_argument("--expected-table-id", default=None)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--provider-bin", type=Path, help="Path to the Rust delta-rs provider reader")
    mode.add_argument("--transport-only", action="store_true", help="Exercise HTTP transport without executing SQL")
    parser.add_argument("--evidence-out", type=Path, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        ensure_no_ambient_storage_credentials()
        token = _read_token(args.token_file)
        evidence = run_governed_delta_datafusion_read(
            base_url=args.base_url,
            full_name=args.table,
            delta_version=args.delta_version,
            token=token,
            sql=args.sql,
            uc_prefix=args.uc_prefix,
            table_alias=args.table_alias,
            chunk_bytes=args.chunk_bytes,
            timeout_seconds=args.timeout_seconds,
            expected_tenant=args.expected_tenant,
            expected_workspace=args.expected_workspace,
            expected_table_id=args.expected_table_id,
            provider_bin=args.provider_bin,
        )
    except ProofError as err:
        sys.stderr.write(json.dumps(err.to_dict(), sort_keys=True) + "\n")
        return 1

    rendered = json.dumps(evidence, sort_keys=True, indent=2) + "\n"
    if args.evidence_out is not None:
        args.evidence_out.write_text(rendered, encoding="utf-8")
    sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
