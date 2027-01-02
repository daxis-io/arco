//! No snapshot, export or restore may carry the hold records.
//!
//! A restored copy of an old hold set would drop the protection of every later hold.

use serde_json::json;

use super::super::{ENROLLMENT_PATH, HOLD_SET_PATH};
use super::{assert_refused, label};
use crate::workspace_snapshot::{LegacyCompatibilityArtifact, RequiredObject, RequiredObjectKind};

const KIND: RequiredObjectKind = RequiredObjectKind::Other;
const REFUSAL: &str = "managed Delta hold records are not part of a retained cut";

fn sha256() -> String {
    format!("sha256:{}", label("object"))
}

#[test]
fn hold_records_cannot_be_required_objects() {
    for path in [
        HOLD_SET_PATH,
        ENROLLMENT_PATH,
        "retention/managed-delta-holds/v2/other.json",
    ] {
        assert_refused(RequiredObject::new(path, 1, KIND, sha256()), REFUSAL);
        assert_refused(LegacyCompatibilityArtifact::new(path, sha256()), REFUSAL);

        // A stored manifest skips the constructors, so its reader validates again.
        let object = RequiredObject::new("other", 1, KIND, sha256()).unwrap();
        let mut object = json!(object);
        object["relative_path"] = json!(path);
        let object: RequiredObject = serde_json::from_value(object).unwrap();
        assert_refused(object.validate(), REFUSAL);
        let artifact = LegacyCompatibilityArtifact::new("other", sha256()).unwrap();
        let mut artifact = json!(artifact);
        artifact["relative_path"] = json!(path);
        let artifact: LegacyCompatibilityArtifact = serde_json::from_value(artifact).unwrap();
        assert_refused(artifact.validate(), REFUSAL);
    }
}

/// Records of the released pins stay available to snapshots.
#[test]
fn neighboring_paths_remain_allowed() {
    for path in [
        "retention/managed-delta/descriptor.json",
        "retention/managed-delta-holds.json",
    ] {
        RequiredObject::new(path, 1, KIND, sha256()).unwrap();
        LegacyCompatibilityArtifact::new(path, sha256()).unwrap();
    }
}
