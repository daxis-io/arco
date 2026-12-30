//! Synthetic schemas and bulk loading for tests and measurements.
//!
//! The production commands are in the catalog crate and use [`PointTxn`] directly.

use super::*;
use crate::format::{
    Cell, CheckpointWriter, MAX_CHECKPOINT_ENTRIES, MAX_PACK, MAX_PACK_INDEX, MAX_PACK_PAGES,
    MAX_PACKS, WIDTH, WRITE_PAGE,
};

/// Allocation of synthetic roots in tests and measurements. No server uses it.
pub const FIXTURE_ALLOCATION: Allocation = Allocation::new(
    uuid::Uuid::from_u128(0x018f0000_0000_7000_8000_000000000001),
    FIRST_INCARNATION,
);
const FIRST_TIME_MS: i64 = 1_600_000_000_000;

/// Small schema result, which is not a production catalog record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    /// Stable identity derived from root and original request ID.
    pub id: String,
    /// Existing parent catalog identifier.
    pub catalog_id: String,
    /// Schema name.
    pub name: String,
}

/// Original result and the work of this request.
#[derive(Clone, Debug)]
pub struct Outcome {
    /// Exact committed revision, including for a duplicate request.
    pub token: Token,
    /// Original schema result.
    pub schema: Schema,
    /// Whether a committed receipt was reused.
    pub duplicate: bool,
    /// Actual local and storage work.
    pub work: Work,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    catalog: String,
    name: String,
    schema: Schema,
    commit_id: String,
    revision: u64,
}

/// A staged create, or the original result of a repeated one.
pub struct Prepared {
    request: String,
    schema: Schema,
    state: State,
}
enum State {
    Staged(Box<PointTxn>),
    Replayed(Box<Outcome>),
}

fn component(value: &str) -> Result<()> {
    let known = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
    if value.is_empty() || value.len() > 64 || !value.bytes().all(known) {
        return Err(invalid(
            "fixture identifiers require 1..64 ASCII letters, digits, _ or -",
        ));
    }
    Ok(())
}
fn catalog_key(catalog: &str) -> String {
    format!("kv/catalog/{catalog}")
}
fn name_key(catalog: &str, name: &str) -> String {
    format!("kv/schema/name/{catalog}/{name}")
}
fn row_key(id: &str) -> String {
    format!("kv/schema/row/{id}")
}
fn receipt_key(request: &str) -> String {
    format!("receipt/{request}")
}

impl Authority {
    /// Prepares a schema-shaped create. Authorization is outside this interface.
    pub async fn prepare_create(
        &self,
        catalog: &str,
        name: &str,
        request: &str,
    ) -> Result<Prepared> {
        for part in [catalog, name, request] {
            component(part)?;
        }
        let txn = self.begin_points().await?;
        self.prepare_on(txn, catalog, name, request).await
    }

    async fn prepare_on(
        &self,
        mut txn: PointTxn,
        catalog: &str,
        name: &str,
        request: &str,
    ) -> Result<Prepared> {
        if let Some((bytes, _)) = txn.get(&receipt_key(request)).await? {
            let receipt: Receipt = serde_json::from_slice(&bytes)?;
            if receipt.catalog != catalog || receipt.name != name {
                return Err(invalid("request payload changed"));
            }
            let token = txn
                .source_token(&receipt.commit_id, receipt.revision)
                .await?;
            return Ok(Prepared {
                request: request.into(),
                schema: receipt.schema.clone(),
                state: State::Replayed(Box::new(Outcome {
                    token,
                    schema: receipt.schema,
                    duplicate: true,
                    work: txn.work().clone(),
                })),
            });
        }
        let schema = self.stage_create(&mut txn, catalog, name, request).await?;
        Ok(Prepared {
            request: request.into(),
            schema,
            state: State::Staged(Box::new(txn)),
        })
    }

    /// Stages the four cells of one create in the open command of `txn`.
    pub async fn stage_create(
        &self,
        txn: &mut PointTxn,
        catalog: &str,
        name: &str,
        request: &str,
    ) -> Result<Schema> {
        if txn.get(&catalog_key(catalog)).await?.is_none() {
            return Err(invalid("parent catalog missing"));
        }
        if txn.get(&name_key(catalog, name)).await?.is_some() {
            return Err(invalid("schema name occupied"));
        }
        let schema = Schema {
            id: format::digest(self.scope(), "fixture-schema", request.as_bytes()),
            catalog_id: catalog.into(),
            name: name.into(),
        };
        let receipt = Receipt {
            catalog: catalog.into(),
            name: name.into(),
            schema: schema.clone(),
            commit_id: txn.logical_id().into(),
            revision: txn.revision(),
        };
        let audit = format!("audit/{:020}/{:02}", txn.revision(), txn.command());
        txn.put(&name_key(catalog, name), schema.id.as_bytes().to_vec())
            .await?;
        txn.put(&row_key(&schema.id), encode(&schema)?).await?;
        txn.put(&receipt_key(request), encode(&receipt)?).await?;
        txn.put(&audit, encode(&schema)?).await?;
        Ok(schema)
    }

    /// Publishes a staged create. A lost reply is a success only if the receipt
    /// and the commit ID prove it.
    pub async fn publish(&self, prepared: Prepared) -> Result<Outcome> {
        let txn = match prepared.state {
            State::Replayed(outcome) => return Ok(*outcome),
            State::Staged(txn) => *txn,
        };
        if !Arc::ptr_eq(&self.context, &txn.authority.context) {
            return Err(invalid("prepared command belongs to another authority"));
        }
        let attempt = txn.attempt();
        let (result, work) = txn.publish_tracked().await;
        let schema = prepared.schema;
        let token = match result {
            Err(Error::Ambiguous) => {
                // One new HEAD read serves the proof and the receipt.
                let Ok(mut current) = self.begin_points().await else {
                    return Err(Error::Ambiguous);
                };
                let Ok(Resolution::Published(token)) = current.resolve(&attempt).await else {
                    return Err(Error::Ambiguous);
                };
                let replay = self
                    .prepare_on(current, &schema.catalog_id, &schema.name, &prepared.request)
                    .await;
                let Ok(Prepared {
                    state: State::Replayed(mut outcome),
                    ..
                }) = replay
                else {
                    return Err(Error::Ambiguous);
                };
                if outcome.token != *token || outcome.schema != schema {
                    return Err(Error::Ambiguous);
                }
                outcome.work.add(&work);
                return Ok(*outcome);
            }
            result => result?,
        };
        Ok(Outcome {
            token,
            schema,
            duplicate: false,
            work,
        })
    }

    /// Creates a schema with its name, receipt and audit row in one commit.
    pub async fn create_schema(&self, catalog: &str, name: &str, request: &str) -> Result<Outcome> {
        self.publish(self.prepare_create(catalog, name, request).await?)
            .await
    }

    /// Returns the pages that a stored HEAD holds itself, to measure their sizes.
    pub fn inline_pages_fixture(&self, head: &Bytes) -> Result<BTreeMap<String, Bytes>> {
        Ok(self.open_head(head)?.pages().clone())
    }

    /// Loads one catalog with up to 100,000 schemas into packs before a measurement.
    pub async fn initialize_fixture(&self, catalog: &str, schemas: usize) -> Result<Token> {
        component(catalog)?;
        if schemas > 100_000 {
            return Err(Error::Limit("fixture schemas"));
        }
        let mut rows = BTreeMap::from([(catalog_key(catalog), catalog.as_bytes().to_vec())]);
        for number in 0..schemas {
            let schema = Schema {
                id: format!("seed_{number:06}"),
                catalog_id: catalog.into(),
                name: format!("existing_{number:06}"),
            };
            rows.insert(
                name_key(catalog, &schema.name),
                schema.id.as_bytes().to_vec(),
            );
            rows.insert(row_key(&schema.id), encode(&schema)?);
        }
        self.initialize_rows_fixture(rows).await
    }

    /// Loads rows into full pages before a measurement, without warming the cache.
    pub async fn initialize_rows_fixture(&self, rows: BTreeMap<String, Vec<u8>>) -> Result<Token> {
        let rows = rows
            .into_iter()
            .map(|(key, value)| (key, (value, None)))
            .collect();
        self.initialize_history_fixture(rows, WIDTH).await
    }

    /// Loads rows with optional expiry times into pages of `fill` entries.
    ///
    /// Pages go to as many packs as they need. Each pack holds one revision, and
    /// only the last one is readable, as if older history had been trimmed. This is
    /// not a migration or a restore.
    pub async fn initialize_history_fixture(
        &self,
        rows: BTreeMap<String, (Vec<u8>, Option<i64>)>,
        fill: usize,
    ) -> Result<Token> {
        // This loader bypasses commands and trims history. Identity allows neither.
        if self.is_identity() {
            return Err(Error::Unsupported("tenant identity history fixture"));
        }
        if !(8..=WIDTH).contains(&fill) || rows.len() > 1_000_000 {
            return Err(Error::Limit("fixture rows"));
        }
        let mut loader = Loader {
            authority: self,
            packs: Vec::new(),
            pages: Pages::new(),
            bytes: 0,
        };
        let mut trees = [Vec::new(), Vec::new()];
        for (key, (value, expires_at_ms)) in rows {
            trees[tree_of(&key)].push((
                key,
                Cell {
                    generation: 0,
                    expires_at_ms,
                    value,
                    object: None,
                },
            ));
        }
        let [catalog, records] = trees;
        let catalog = loader.tree(catalog, fill).await?;
        let records = loader.tree(records, fill).await?;
        loader.finish(catalog, records).await
    }
}

/// Writes pages in order, so that every page is at least as new as its children.
struct Loader<'a> {
    authority: &'a Authority,
    packs: Vec<PackRef>,
    pages: Pages,
    bytes: usize,
}

impl Loader<'_> {
    async fn tree(&mut self, cells: Vec<(String, Cell)>, fill: usize) -> Result<Ref> {
        let mut nodes: Vec<Vec<(String, Cell)>> = vec![Vec::new()];
        let mut bytes = 32;
        for cell in cells {
            let size = encode(&cell)?.len() + 1;
            let open = nodes.last().map_or(0, Vec::len);
            if open == fill || (open > 0 && bytes + size > WRITE_PAGE) {
                nodes.push(Vec::new());
                bytes = 32;
            }
            bytes += size;
            if let Some(node) = nodes.last_mut() {
                node.push(cell);
            }
        }
        let mut level = self
            .level(nodes.into_iter().map(Node::Leaf).collect())
            .await?;
        while level.len() > 1 {
            let nodes = level
                .chunks(fill)
                .map(|chunk| Node::Branch(chunk.to_vec()))
                .collect();
            level = self.level(nodes).await?;
        }
        level.pop().ok_or_else(|| invalid("fixture root"))
    }

    async fn level(&mut self, mut nodes: Vec<Node>) -> Result<Vec<Ref>> {
        if nodes.len() > 1
            && nodes.last().is_some_and(tree::underfull)
            && let (Some(last), Some(before)) = (nodes.pop(), nodes.pop())
        {
            nodes.extend(tree::cut(tree::join(before, last)?)?);
        }
        let mut level = Vec::with_capacity(nodes.len());
        for node in nodes {
            level.push(self.page(&node).await?);
        }
        Ok(level)
    }

    async fn page(&mut self, node: &Node) -> Result<Ref> {
        let scope = self.authority.scope();
        let (page, bytes) = format::encode_page(scope, node, self.revision())?;
        // The last pack also needs room for its root, so leave a margin.
        if self.pages.len() == MAX_PACK_PAGES
            || self.bytes + bytes.len() > MAX_PACK - MAX_PACK_INDEX
        {
            self.flush(Vec::new()).await?;
            return Box::pin(self.page(node)).await;
        }
        self.bytes += bytes.len();
        self.pages.insert(page.digest.clone(), bytes);
        Ok(page)
    }

    fn revision(&self) -> u64 {
        self.packs.len() as u64
    }

    async fn flush(&mut self, roots: Vec<Root>) -> Result<()> {
        let revision = self.revision();
        let pages = std::mem::take(&mut self.pages);
        self.bytes = 0;
        let (pack, _, object) = format::encode_pack(
            self.authority.scope(),
            &new_id(),
            0,
            (revision, revision),
            roots,
            &pages,
        )?;
        self.authority
            .upload(
                &format::pack_path(&pack.object),
                &object,
                &mut Work::default(),
            )
            .await?;
        self.packs.push(pack);
        Ok(())
    }

    async fn finish(mut self, catalog: Ref, records: Ref) -> Result<Token> {
        let authority = self.authority;
        let scope = authority.scope();
        let allocation = authority.context.allocation;
        let attempt = new_id();
        let revision = self.revision();
        let root = Root {
            revision,
            commit_id: format::commit_id(scope, &allocation, revision, &attempt)?,
            committed_at_ms: FIRST_TIME_MS,
            catalog,
            records,
        };
        self.flush(vec![root.clone()]).await?;
        let mut head = Head::genesis(scope, allocation, &attempt, RETENTION_MS, FIRST_TIME_MS)?;
        head.set_pages(Pages::new());
        head.metadata.history.oldest = revision;
        head.metadata.current = root.clone();
        head.metadata.recent.clear();
        // Keep HEAD as empty as after normal maintenance.
        let old = self.packs.len().saturating_sub(MAX_PACKS / 2);
        let recent = self.packs.split_off(old);
        if !self.packs.is_empty() {
            let object = new_id();
            let mut writer = CheckpointWriter::new(scope, &object, 0);
            let mut level = Vec::new();
            for packs in self.packs.chunks(MAX_CHECKPOINT_ENTRIES) {
                level.push(writer.push(&CheckpointPage::Leaf(packs.to_vec()))?);
            }
            let pointer = if level.len() > 1 {
                writer.push(&CheckpointPage::Branch(level))?
            } else {
                level.pop().ok_or_else(|| invalid("fixture checkpoint"))?
            };
            authority
                .upload(
                    &format::checkpoint_path(&object),
                    &writer.finish()?,
                    &mut Work::default(),
                )
                .await?;
            head.metadata.checkpoint = Some(pointer);
        }
        head.metadata.packs = recent;
        authority.create_head(&head).await?;
        Ok(authority.token(root))
    }
}
