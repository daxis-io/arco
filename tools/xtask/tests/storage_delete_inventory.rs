//! Reviewer reminder, not a guarantee. This scans rustfmt-formatted source,
//! not expanded macros, dynamic dispatch or a call graph. Review new wrapper
//! names and key provenance even when the inventory passes. Multiline method
//! paths and aliases can evade this line-based check.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

const HTTP: &str = "HTTP route registration only";
const LOGICAL: &str = "Transaction tombstone for a logical row";
const CATALOG: &str = "Catalog mutation delegates logical deletion";

// File, enclosing function and call line. Count identical calls separately.
#[rustfmt::skip]
const REVIEWED: &[(&str, &str)] = &[
    ("arco-api/src/bin/arco_control_store_worker.rs clear_selected_job match storage.delete(&selected_job_path(domain)).await {", "Worker cleanup of the domain selected-job key"),
    ("arco-api/src/bin/arco_control_store_worker.rs finish_into clear_selected_job(storage, &self.domain, self.kind).await", "Worker wrapper clears a finished job"),
    ("arco-api/src/bin/arco_control_store_worker.rs apply_recovery_disposition clear_selected_job(storage, domain, kind).await?;", "Worker wrapper clears an abandoned job"),
    ("arco-api/src/bin/arco_control_store_worker.rs apply_recovery_disposition clear_selected_job(storage, domain, kind).await?;", "Worker wrapper clears a job abandoned after replay failure"),
    ("arco-api/src/openapi.rs  crate::routes::namespaces::delete_namespace,", "OpenAPI handler reference only"),
    ("arco-api/src/routes/delta.rs probe_managed_delta_storage storage.delete(&path).await.map_err(backend_failure)?;", "Probe cleanup of the managed storage test key"),
    ("arco-api/src/routes/namespaces.rs delete_namespace .delete_native_namespace(&name, options)", CATALOG),
    ("arco-api/src/routes/namespaces.rs routes get(get_namespace).delete(delete_namespace),", HTTP),
    ("arco-api/src/routes/storage_governance.rs routes put(create_managed_root).delete(revoke_managed_root),", HTTP),
    ("arco-api/src/routes/tables.rs routes get(get_table).put(update_table).delete(drop_table),", HTTP),
    ("arco-api/src/worker_pull_pilot.rs delete self.backend.delete(&self.physical(path)?).await", "Pilot wrapper maps logical keys to physical storage"),
    ("arco-catalog/src/authz/tenant_probe.rs reconcile_prepared_grant_event txn.delete(PENDING_NATIVE_GRANT_KEY).await?;", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs apply_command FrozenCommand::DeleteCatalog { name, force } => delete_catalog(txn, name, *force).await,", CATALOG),
    ("arco-catalog/src/catalog_authority.rs apply_command } => delete_schema(txn, catalog, name, *force).await,", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_catalog delete_schema_record(txn, schema_key, schema, true).await?;", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_schema delete_schema_record(txn, key, record, force).await?;", CATALOG),
    ("arco-catalog/src/catalog_authority.rs drop_table delete_table_record(txn, index_key, record).await?;", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_schema_record delete_table_record(txn, index_key, table).await?;", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_catalog Self::ControlV1(authority) => authority.delete_catalog(name, force, opts).await,", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_catalog Self::Legacy { writer, .. } => writer.delete_catalog(name, force, opts).await,", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_catalog txn.delete(&index_key).await?;", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs delete_catalog txn.delete(&object_key(CATALOG_KIND, &record.id)).await?;", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs delete_native_namespace .delete_schema_in_catalog(\"default\", name, false, opts)", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_native_namespace Self::Legacy { writer, .. } => writer.delete_namespace(name, opts).await,", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_schema .delete_schema_in_catalog(catalog, schema, force, opts)", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_schema .delete_schema_in_catalog(catalog, schema, force, opts)", CATALOG),
    ("arco-catalog/src/catalog_authority.rs delete_schema_record txn.delete(&name_index_key(", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs delete_schema_record txn.delete(&object_key).await", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs delete_table_record txn.delete(&index_key).await?;", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs delete_table_record txn.delete(&key).await?;", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs delete_table_record txn.delete(&object_key(TABLE_KIND, &table.id)).await", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs expire_audit_partitions self.storage.delete(path).await.map_err(|error| {", "Audit expiry of selected catalog audit partitions"),
    ("arco-catalog/src/catalog_authority.rs patch_catalog txn.delete(&old_index).await?;", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs patch_schema txn.delete(&old_index).await?;", LOGICAL),
    ("arco-catalog/src/catalog_authority.rs rename_table txn.delete(&old_index).await?;", LOGICAL),
    ("arco-catalog/src/managed_delta_snapshot/reclamation.rs delete .delete_memory_if_versions_match(path, version, &witnesses)", "Memory-only pin removal checks target and witness versions"),
    ("arco-catalog/src/managed_delta_snapshot/reclamation.rs reclaim_at .delete(index, &mut epoch, &mut guard, &mut budget)", "Legacy pin sweep delegates a selected slot to guarded removal"),
    ("arco-catalog/src/reconciler.rs repair_deletions_coordinated match epoch.delete(&issue.path).await {", "Catalog repair passes a planned issue to the retention epoch"),
    ("arco-catalog/src/retention_coordination.rs delete match self.storage.delete(path).await {", "Legacy epoch wrapper tracks uncertain outcomes"),
    ("arco-catalog/src/retention_coordination.rs delete_reclaimable .delete(path)", "Reclamation wrapper dispatches fenced control object removal"),
    ("arco-catalog/src/state_store/control_mvp.rs collect_gc_page_at epoch.delete_reclaimable(&candidate.path).await?;", "Control GC delegates each reclaimable page candidate"),
    ("arco-catalog/src/state_store/projection_outbox_acks.rs retire_acknowledgements txn.delete(&key).await?;", LOGICAL),
    ("arco-catalog/src/state_store/shadow_replay.rs import_rows_into_shadow txn.delete(existing.key()).await?;", LOGICAL),
    ("arco-catalog/src/storage_allocation.rs delete self.owner.data_backend.delete(path).await", "Allocation wrapper forwards to the assigned data backend"),
    ("arco-core/src/audit.rs expire_at storage.delete(&object.path).await?;", "Audit expiry of aged records and completed attempts"),
    ("arco-core/src/audit.rs expire_at storage.delete(&object.path).await?;", "Audit expiry of aged records and completed attempts"),
    ("arco-core/src/audit.rs expire_at storage.delete(&outcome_path).await?;", "Audit expiry of the paired outcome"),
    ("arco-core/src/audit.rs probe storage.delete(&path).await?;", "Audit health probe removes its temporary key"),
    ("arco-core/src/lock.rs delete_memory_if_versions_match self.storage.delete_memory_if_versions_match(", "Memory lease wrapper passes the version witnesses"),
    ("arco-core/src/root_storage.rs delete <ScopedStorage as StorageBackend>::delete(self.storage(), path).await", "Root backend delegates through scoped storage"),
    ("arco-core/src/root_storage.rs delete self.storage().delete(path).await", "Root API delegates through scoped storage"),
    ("arco-core/src/scoped_storage.rs delete self.backend.delete(&self.scoped_path(path)).await", "Scoped API and backend validate and prepend the authority root"),
    ("arco-core/src/scoped_storage.rs delete self.backend.delete(&self.scoped_path(path)).await", "Scoped API and backend validate and prepend the authority root"),
    ("arco-core/src/scoped_storage.rs delete_memory_if_versions_match backend.delete_if_versions_match(", "Scoped memory wrapper binds the target and witness keys"),
    ("arco-core/src/storage.rs delete .remove(path);", "Memory backend removes a key unconditionally"),
    ("arco-core/src/storage.rs delete_if_versions_match Ok(objects.remove(path).is_some())", "Memory backend removes a key after atomic version checks"),
    ("arco-flow/src/orchestration/compactor/reconciler.rs delete_prefix self.storage.delete(&path).await?;", "Flow batch helper removes listed keys one at a time"),
    ("arco-flow/src/orchestration/compactor/reconciler.rs repair_with_scope let (deleted_objects, deleted_bytes) = self.delete_prefix(prefix).await?;", "Flow repair delegates unprotected base and L0 directories"),
    ("arco-flow/src/orchestration/compactor/reconciler.rs repair_with_scope let (deleted_objects, deleted_bytes) = self.delete_prefix(prefix).await?;", "Flow repair delegates unprotected base and L0 directories"),
    ("arco-flow/src/orchestration/compactor/reconciler.rs repair_with_scope self.storage.delete(manifest_path).await?;", "Flow repair removes an unprotected orchestration manifest"),
    ("arco-flow/src/orchestration/compactor/service.rs compact_events_internal if self.tombstone_mode.emits() && manifest.delete_channel_markers_complete() {", "Logical predicate checks tombstone coverage only"),
    ("arco-iceberg/src/gc.rs clean_receipts_in_prefix match self.storage.delete(&obj.path).await {", "Iceberg receipt expiry checks a direct child of the dated event prefix"),
    ("arco-iceberg/src/pointer.rs delete .delete(&path)", "Iceberg pointer store derives the key from a UUID"),
    ("arco-iceberg/src/openapi.rs  crate::routes::namespaces::delete_namespace,", "OpenAPI handler reference only"),
    ("arco-iceberg/src/routes/namespaces.rs delete_namespace .delete_native_namespace(&namespace_name, options)", CATALOG),
    ("arco-iceberg/src/routes/namespaces.rs routes .delete(delete_namespace),", HTTP),
    ("arco-iceberg/src/routes/publish_table.rs roll_back if wrote_metadata && let Err(e) = self.storage.delete(&self.metadata_path).await {", "Rollback removes only the fresh UUID file this request created with DoesNotExist"),
    ("arco-iceberg/src/routes/tables.rs drop_table if let Err(e) = storage.delete(&pointer_path).await {", "Iceberg drop derives the pointer key from a UUID"),
    ("arco-iceberg/src/routes/tables.rs routes .delete(drop_table),", HTTP),
    ("arco-storage-azure/src/lib.rs delete self.inner.delete(path).await", "Azure wrapper delegates to the object store adapter"),
    ("arco-storage-gcs/src/lib.rs delete self.inner.delete(path).await", "GCS wrapper delegates to the object store adapter"),
    ("arco-storage-object-store/src/lib.rs delete match self.store.delete(&ObjectStorePath::from(path)).await {", "Object store adapter dispatches a single key"),
    ("arco-storage-s3/src/lib.rs delete self.inner.delete(path).await", "S3 wrapper delegates to the object store adapter"),
    ("arco-storage-s3/src/lib.rs delete_exact_incarnation .delete_version_once(&target.key, &target.version)", "S3 exact deletion sends the key and version once"),
    ("arco-uc/src/openapi.rs  crate::routes::catalogs::delete_catalog,", "OpenAPI handler reference only"),
    ("arco-uc/src/openapi.rs  crate::routes::schemas::delete_schema,", "OpenAPI handler reference only"),
    ("arco-uc/src/openapi.rs  crate::routes::tables::delete_table,", "OpenAPI handler reference only"),
    ("arco-uc/src/routes/catalogs.rs delete_catalog .delete_catalog(&name, force, common::writer_options(&state, &ctx))", CATALOG),
    ("arco-uc/src/routes/catalogs.rs routes .delete(delete_catalog),", HTTP),
    ("arco-uc/src/routes/external_locations.rs routes put(create_managed_root).delete(revoke_managed_root),", HTTP),
    ("arco-uc/src/routes/permissions.rs routes put(update_table_select).delete(update_table_select),", HTTP),
    ("arco-uc/src/routes/schemas.rs delete_schema .delete_schema(", CATALOG),
    ("arco-uc/src/routes/schemas.rs routes get(get_schema).patch(update_schema).delete(delete_schema),", HTTP),
    ("arco-uc/src/routes/tables.rs delete_table if let Err(err) = storage.delete(&pointer_path).await {", "Unity Catalog drop derives the Iceberg pointer key from a UUID"),
    ("arco-uc/src/routes/tables.rs routes .route(\"/tables/:full_name\", get(get_table).delete(delete_table))", HTTP),
];

fn scan(dir: &Path, root: &Path, found: &mut BTreeMap<String, usize>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if path.is_dir() {
            if name != "tests" && !name.ends_with("_tests") {
                scan(&path, root, found);
            }
            continue;
        }
        // A test_ prefix alone can name a production module. Scan those files too.
        if !name.ends_with(".rs") || name == "tests.rs" || name.ends_with("_tests.rs") {
            continue;
        }
        let file = path
            .strip_prefix(root)
            .unwrap()
            .to_str()
            .unwrap()
            .replace('\\', "/");
        let source = fs::read_to_string(&path).unwrap();
        // capacity_design is a cfg(test) module. S3 qualification is a feature-gated
        // test driver outside the deployed binaries and the provider library.
        if file == "arco-catalog/src/state_store/control_mvp/capacity_design.rs"
            || file == "arco-storage-s3/src/bin/qualification.rs"
            || file.starts_with("arco-storage-s3/src/bin/qualification/")
            || source.starts_with("#![cfg(test)]")
        {
            continue;
        }
        let mut function = "";
        let mut test = false;
        for line in source.lines() {
            if line.trim_start().starts_with("//") || line.is_empty() {
                continue;
            }
            if line.starts_with("#[cfg(test)]") || line.starts_with("#[cfg(all(test,") {
                test = true;
                continue;
            }
            if test {
                if line.starts_with(['#', ' ', ')', ']']) {
                    continue;
                }
                test = false;
                function = "cfg(test)";
                continue;
            }
            if !line.starts_with([' ', '}', ')', ']']) {
                function = "";
            }
            if function == "cfg(test)" {
                continue;
            }
            if let Some((_, rest)) = line.split_once("fn ") {
                function = rest.split(['(', '<', ' ']).next().unwrap();
            }
            let count = delete_sites(&file, line);
            if count > 0 {
                *found
                    .entry(format!("{file} {function} {}", line.trim()))
                    .or_default() += count;
            }
        }
    }
}

fn delete_sites(file: &str, line: &str) -> usize {
    let mut count = 0;
    // Parentheses and turbofish introduce calls. Qualified paths can also be callbacks.
    for (offset, delimiter) in line
        .match_indices(['(', ')', ',', ';'])
        .chain(line.match_indices("::<"))
    {
        let prefix = line[..offset].trim_end();
        let method = prefix
            .rsplit(|c: char| !c.is_alphanumeric() && c != '_')
            .next()
            .unwrap();
        let before = prefix.strip_suffix(method).unwrap().trim_end();
        if !matches!(delimiter, "(" | "::<") && !before.ends_with("::") {
            continue;
        }
        if before.ends_with("fn") || before.ends_with('"') {
            continue;
        }
        if method == "clear_selected_job"
            || method == "delete"
            || method.starts_with("delete_")
            || method.starts_with("batch_delete")
            || method.starts_with("bulk_delete")
            || method == "remove_file"
            || method == "remove_dir_all"
            || method == "remove_dir"
            || (file == "arco-core/src/storage.rs" && method == "remove")
        {
            count += 1;
        }
    }
    count
}

#[test]
fn recognizes_generic_calls_callbacks_and_directory_removal() {
    for line in [
        "store.delete::<T>(p)",
        "items.for_each(StorageBackend::delete)",
        "fs::remove_dir(path)",
    ] {
        assert_eq!(delete_sites("test_driver.rs", line), 1, "{line}");
    }
}

#[test]
fn production_storage_deletes_are_classified() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates");
    let contract = include_str!("storage_access_contract.rs");
    let (_, crates) = contract.split_once("const DEPLOYED_CRATES:").unwrap();
    let (_, crates) = crates.split_once("= [").unwrap();
    let (crates, _) = crates.split_once("];").unwrap();
    let mut found = BTreeMap::new();
    for krate in crates.split('"').skip(1).step_by(2).chain([
        "arco-storage",
        "arco-storage-object-store",
        "arco-storage-azure",
        "arco-storage-gcs",
        "arco-storage-s3",
    ]) {
        scan(&root.join(krate).join("src"), &root, &mut found);
    }
    let mut reviewed = BTreeMap::new();
    for &(site, reason) in REVIEWED {
        assert!(!reason.is_empty());
        *reviewed.entry(site.to_owned()).or_default() += 1;
    }
    for (site, count) in found {
        assert_eq!(
            reviewed.remove(&site),
            Some(count),
            "review delete site: {site}"
        );
    }
    assert!(
        reviewed.is_empty(),
        "remove stale delete entries: {reviewed:?}"
    );
}
