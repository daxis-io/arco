//! Schema creates, and the publisher that commits them through the one HEAD object.

use std::collections::BTreeMap;

use arco_catalog::catalog_authority::schema_point_txn::{
    SchemaCreateFixture, interpret_schema_fixture, schema_fixture_rows,
};
use arco_incremental_catalog_probe::{Authority, Error, Work};
use sha2::{Digest, Sha256};

use crate::harness::{Command, Group, Outcome, Publisher};
use crate::production::{Indexed, key};

const NOW: i64 = 1_700_000_000_000;
/// Bytes of a receipt and of an audit intent of a create, from the page sizes that
/// the commit size job measures on the production codecs.
const RECEIPT: usize = 725;
const INTENT: usize = 1_140;

/// The object, name, receipt and intent keys of one create, as in production.
pub fn keys(id: &str, name: &str) -> [String; 4] {
    let end = &[0_u8, 0][..];
    let hash = hex::encode(Sha256::digest(id));
    [
        key(&[&[1, 2][..], id.as_bytes(), end].concat()),
        key(&[&[2, 2][..], b"parent-id", end, name.as_bytes(), end].concat()),
        key(&[&[3][..], b"create_schema", end, hash.as_bytes(), end].concat()),
        format!("outbox/op-{}", &hash[..32]),
    ]
}

/// New names are spread over the old ones. New identifiers grow, as they do today.
pub fn names(number: usize, schemas: usize) -> (String, String) {
    let place = number * 7_919 % schemas.max(1);
    let id = format!("00000000-0000-7000-8000-{number:012x}");
    (id, format!("existing_{place:06}b{number:04}"))
}

fn padded(text: String, size: usize) -> Vec<u8> {
    format!("{text:x<size$}").into_bytes()
}

/// A catalog in which each of the `schemas` has its receipt and its intent.
pub fn history(schemas: usize) -> BTreeMap<String, (Vec<u8>, Option<i64>)> {
    let catalog = schema_fixture_rows(schemas).unwrap().into_iter();
    let mut rows: BTreeMap<_, _> = catalog
        .map(|(raw, value)| (key(&raw), (value.to_vec(), None)))
        .collect();
    for number in 0..schemas {
        let [_, _, receipt, intent] = keys(&format!("seed_{number:06}"), "");
        rows.insert(receipt, (padded(String::new(), RECEIPT), Some(NOW)));
        rows.insert(intent, (padded(String::new(), INTENT), None));
    }
    rows
}

pub struct Direct {
    pub engine: Authority,
    /// Reads the same HEAD without delay and without being counted. A server knows
    /// its number of packs from the HEAD that it pinned.
    pub unmetered: Authority,
    pub schemas: usize,
}

impl Direct {
    /// Stages the four cells. The interpreter for the first two is the production one.
    async fn stage(
        &self,
        open: &mut Indexed,
        command: &Command,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (id, name) = names(command.number, self.schemas);
        let [_, _, receipt, intent] = keys(&id, &name);
        if open.txn.get(&receipt).await?.is_some() {
            return Err("the command was already saved".into());
        }
        let create = SchemaCreateFixture {
            id: &id,
            catalog: "parent",
            name: &name,
            description: None,
            properties: None,
            storage_root: None,
            occurred_at_ms: NOW,
            owner: Some("alice"),
        };
        interpret_schema_fixture(open, create).await?;
        let place = format!("{} {} ", open.txn.revision(), open.txn.command());
        let value = padded(place, RECEIPT);
        open.txn.put_with_expiry(&receipt, value, NOW).await?;
        open.txn.assert_absent(&intent).await?;
        let value = padded(String::new(), INTENT);
        open.txn.put(&intent, value).await?;
        Ok(())
    }
}

fn outcome(error: &Error) -> Outcome {
    match error {
        Error::Conflict => Outcome::Conflict,
        Error::Backpressure(_) => Outcome::Failed("backpressure"),
        Error::Ambiguous => Outcome::Failed("outcome unknown"),
        Error::Storage(_) => Outcome::Failed("storage"),
        _ => Outcome::Failed("other"),
    }
}

impl Publisher for Direct {
    async fn commit(&self, waiting: &[Command]) -> Group {
        let failed = |taken, outcome, work: &Work| Group {
            taken,
            outcome,
            work: work.clone(),
        };
        let mut open = match Indexed::open(&self.engine).await {
            Ok(open) => open,
            Err(error) => return failed(1, outcome(&error), &Work::default()),
        };
        let mut taken = 0;
        for command in waiting {
            if taken > 0 {
                match open.txn.next_command() {
                    Ok(_) => {}
                    // Creates share only keys that they read, so this is the only
                    // place where the engine sends one to the next revision.
                    Err(Error::NextRevision) => break,
                    Err(error) => return failed(taken, outcome(&error), open.txn.work()),
                }
            }
            taken += 1;
            if let Err(error) = self.stage(&mut open, command).await {
                eprintln!("command {}: {error}", command.number);
                return failed(taken, Outcome::Failed("staging"), open.txn.work());
            }
        }
        let (result, work) = open.txn.publish_tracked_at(NOW).await;
        let outcome = result.map_or_else(|error| outcome(&error), |_| Outcome::Saved);
        Group {
            taken,
            outcome,
            work,
        }
    }

    async fn checkpoint(&self) -> Result<Work, Error> {
        self.engine.checkpoint().await
    }

    async fn packs(&self) -> usize {
        self.unmetered.selected_pack_paths().await.unwrap().1.len()
    }
}
