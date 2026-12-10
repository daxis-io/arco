# Unity Catalog OSS OpenAPI Endpoint Inventory (Pinned)

**Spec SHA256:** `c31a5807e3732a176848e3b1b328be76f78bc9aad502a71ca4e80578b5a8cde0`  
**Spec fixture:** `crates/arco-uc/tests/fixtures/unitycatalog-openapi.yaml`  
**Spec title:** Unity Catalog API  
**Spec version:** 0.1  
**Servers:**
- `http://localhost:8080/api/2.1/unity-catalog`

<!-- BEGIN GENERATED -->

## Catalogs

- `GET /catalogs` _(operationId: `listCatalogs`)_ — List catalogs
- `POST /catalogs` _(operationId: `createCatalog`)_ — Create a catalog
- `DELETE /catalogs/{name}` _(operationId: `deleteCatalog`)_ — Delete a catalog
- `GET /catalogs/{name}` _(operationId: `getCatalog`)_ — Get a catalog
- `PATCH /catalogs/{name}` _(operationId: `updateCatalog`)_ — Update a catalog

## Credentials

- `GET /credentials` _(operationId: `listCredentials`)_ — List credentials
- `POST /credentials` _(operationId: `createCredential`)_ — Create a credential
- `DELETE /credentials/{name}` _(operationId: `deleteCredential`)_ — Delete a credential
- `GET /credentials/{name}` _(operationId: `getCredential`)_ — Get a credential
- `PATCH /credentials/{name}` _(operationId: `updateCredential`)_ — Update a credential

## DeltaCommits

- `GET /delta/preview/commits` _(operationId: `getCommits`)_ — List unbackfilled Delta table commits.
WARNING: This API is experimental and may change in future versions.

- `POST /delta/preview/commits` _(operationId: `commit`)_ — Commit changes to a specified Delta table.
The server has a limit defined in config on how many unbackfilled commits it can hold.
Clients are expected to do active backfill of the commit after committing to UC. So in
most cases the number of unbackfilled commits should be close to zero or one. But if
clients misbehave and unbackfilled commits accumulate beyond the limit, server will
reject further commits until more backfill is done.
Replaying an already-accepted commit (same version and file-name) is an idempotent no-op
that returns 200, so a client that lost the response can safely resend.
WARNING: This API is experimental and may change in future versions.


## External Locations

- `GET /external-locations` _(operationId: `listExternalLocations`)_ — List external locations
- `POST /external-locations` _(operationId: `createExternalLocation`)_ — Create an external location
- `DELETE /external-locations/{name}` _(operationId: `deleteExternalLocation`)_ — Delete an external location
- `GET /external-locations/{name}` _(operationId: `getExternalLocation`)_ — Get an external location
- `PATCH /external-locations/{name}` _(operationId: `updateExternalLocation`)_ — Update an external location

## Functions

- `GET /functions` _(operationId: `listFunctions`)_ — List functions
- `POST /functions` _(operationId: `createFunction`)_ — Create a function.
WARNING: This API is experimental and will change in future versions.

- `DELETE /functions/{name}` _(operationId: `deleteFunction`)_ — Delete a function
- `GET /functions/{name}` _(operationId: `getFunction`)_ — Get a function

## Grants

- `GET /permissions/{securable_type}/{full_name}` _(operationId: `get`)_ — Get permissions
- `PATCH /permissions/{securable_type}/{full_name}` _(operationId: `update`)_ — Update a permission

## Metastores

- `GET /metastore_summary` _(operationId: `summary`)_ — Get metastore summary

## ModelVersions

- `POST /models/versions` _(operationId: `createModelVersion`)_ — Create a model version.

- `GET /models/{full_name}/versions` _(operationId: `listModelVersions`)_ — List model versions of the specified registered model.
- `DELETE /models/{full_name}/versions/{version}` _(operationId: `deleteModelVersion`)_ — Delete a model version
- `GET /models/{full_name}/versions/{version}` _(operationId: `getModelVersion`)_ — Get a model version
- `PATCH /models/{full_name}/versions/{version}` _(operationId: `updateModelVersion`)_ — Update a model version
- `PATCH /models/{full_name}/versions/{version}/finalize` _(operationId: `finalizeModelVersion`)_ — Finalize a model version

## RegisteredModels

- `GET /models` _(operationId: `listRegisteredModels`)_ — List models
- `POST /models` _(operationId: `createRegisteredModel`)_ — Create a model.
WARNING: This API is experimental and will change in future versions.

- `DELETE /models/{full_name}` _(operationId: `deleteRegisteredModel`)_ — Delete a specified registered model.
- `GET /models/{full_name}` _(operationId: `getRegisteredModel`)_ — Get a specified registered model
- `PATCH /models/{full_name}` _(operationId: `updateRegisteredModel`)_ — Update a registered model

## Schemas

- `GET /schemas` _(operationId: `listSchemas`)_ — List schemas
- `POST /schemas` _(operationId: `createSchema`)_ — Create a schema
- `DELETE /schemas/{full_name}` _(operationId: `deleteSchema`)_ — Delete a schema
- `GET /schemas/{full_name}` _(operationId: `getSchema`)_ — Get a schema
- `PATCH /schemas/{full_name}` _(operationId: `updateSchema`)_ — Update a schema

## Tables

- `POST /staging-tables` _(operationId: `createStagingTable`)_ — Create a staging table
- `GET /tables` _(operationId: `listTables`)_ — List tables
- `POST /tables` _(operationId: `createTable`)_ — Create a table. Only external table creation is supported.
WARNING: This API is experimental and will change in future versions.

- `DELETE /tables/{full_name}` _(operationId: `deleteTable`)_ — Delete a table
- `GET /tables/{full_name}` _(operationId: `getTable`)_ — Get a table

## TemporaryCredentials

- `POST /temporary-model-version-credentials` _(operationId: `generateTemporaryModelVersionCredentials`)_ — Generate temporary model version credentials. These credentials are used by clients to write and retrieve model artifacts from the model versions external storage location.
- `POST /temporary-path-credentials` _(operationId: `generateTemporaryPathCredentials`)_ — Generate temporary path credentials.
- `POST /temporary-table-credentials` _(operationId: `generateTemporaryTableCredentials`)_ — Generate temporary table credentials.
- `POST /temporary-volume-credentials` _(operationId: `generateTemporaryVolumeCredentials`)_ — Generate temporary volume credentials.

## Volumes

- `GET /volumes` _(operationId: `listVolumes`)_ — List Volumes
- `POST /volumes` _(operationId: `createVolume`)_ — Create a Volume
- `DELETE /volumes/{name}` _(operationId: `deleteVolume`)_ — Delete a Volume
- `GET /volumes/{name}` _(operationId: `getVolume`)_ — Get a Volume
- `PATCH /volumes/{name}` _(operationId: `updateVolume`)_ — Update a Volume

<!-- END GENERATED -->

## Manual annotations

<!-- BEGIN MANUAL -->
These endpoint groups are prior art and compatibility targets, not Arco's
architectural source of truth. Production-backed compatibility routes must be
adapters over Arco-native stable IDs, ledger-backed state, compiled
authorization decisions, and pointer-published projections.

These endpoint groups are prior art and compatibility targets, not Arco's
architectural source of truth. Production-backed compatibility routes must be
adapters over Arco-native stable IDs, ledger-backed state, compiled
authorization decisions, and pointer-published projections.

Route-level support status is checked in code through `arco_uc::support`.
Mounted implemented or compatible-partial routes execute normally. Known
unsupported and planned UC operations return the UC error envelope with HTTP
`501` and `NOT_SUPPORTED`; unknown non-UC paths remain `404`. Generated OpenAPI
operations carry `x-arco-support-level`, `x-arco-native-backing`, and
`x-arco-authz-boundary` extensions.

The `501` contract applies at the configured UC mount prefix; registry matching
itself remains facade-relative. The table summarizes route-level registry
entries, so mixed groups list their callable and rejected operations separately.

| Endpoint group | Route-level Arco support | Notes |
|---|---|---|
| Catalogs | `implemented` | Backed by authoritative Arco catalog state for implemented catalog metadata fields. Create, update, and delete enforce compiled grants (see [Catalog Privilege Matrix](catalog-privilege-matrix.md)); get/list remain workspace-scoped reads. |
| Schemas | `implemented` | Backed by authoritative Arco catalog state for implemented schema metadata fields. Create, update, and delete enforce compiled grants (see [Catalog Privilege Matrix](catalog-privilege-matrix.md)); get/list remain workspace-scoped reads. |
| Tables | Mixed: table create/get/list/delete is `implemented`; `POST /staging-tables` is `known-unsupported` | Table create/get/list/delete uses Arco catalog state for implemented fields. Create and delete enforce compiled grants; get/list remain workspace-scoped reads. New native registrations default to Delta Lake; Iceberg and plain Parquet are explicit table-format surfaces. Managed Delta governance remains active work. Managed-table staging protocol remains unsupported. |
| DeltaCommits | `compatible-partial` | Coordinator mechanics exist; stronger catalog-bound managed Delta validation is planned. |
| Grants | Mixed: `GET /permissions` is `compatible-partial`; `PATCH /permissions` is `known-unsupported` | GET reads injected compiled assignments. PATCH, writer-backed grant mutation/persistence, grant-option enforcement, mutation audit, and native grants store parity remain unsupported or planned. |
| Credentials | Mixed: pinned UC `/credentials` routes are `known-unsupported`; Arco-native `/storage-credentials` create/list/get is `compatible-partial` | The Arco-native path uses scoped metastore ledger state and redacted responses. Provider credential material/secret integration, update/delete, service credentials, and system-table exposure remain planned. |
| External Locations | Mixed: create/list/get is `compatible-partial`; update/delete is `known-unsupported` | Create/list/get uses scoped metastore ledger state, canonical paths, and overlap checks. Update/delete, broader binding lifecycle, native governance writer parity, and system-table exposure remain planned. |
| TemporaryCredentials | Mixed: table/path credentials are `compatible-partial`; volume/model credentials are `known-unsupported` | Table/path credential routes use compiled authorization and published storage governance. Provider token material, revocation metadata, volume/model vending, and full parity remain planned or unsupported. |
| Volumes | `planned` | Product object family is planned; do not treat route parity as authoritative behavior. |
| Functions | `planned` | Metadata object family is planned; execution semantics are out of first-tranche scope. |
| RegisteredModels / ModelVersions | `planned` | Metadata and artifact ownership are planned before model-version credential vending. |
| Metastores | `known-unsupported` | Pinned `/metastore_summary` is not mounted in this facade; Arco does not depend on a UC metastore service. |
<!-- END MANUAL -->
