//! Retention settings for catalog repair.

use serde::{Deserialize, Serialize};

/// Retention policy for Full catalog repair.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RetentionPolicy {
    /// Retained for compatibility. Repair keeps every versioned snapshot.
    pub keep_snapshots: u32,

    /// Minimum object age in hours before repair can delete it.
    pub delay_hours: u32,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            keep_snapshots: 10,
            delay_hours: 24,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_policy() {
        let policy = RetentionPolicy::default();
        assert_eq!(policy.keep_snapshots, 10);
        assert_eq!(policy.delay_hours, 24);
    }

    #[test]
    fn test_serde_roundtrip() {
        let policy = RetentionPolicy::default();
        let json = serde_json::to_string(&policy).expect("serialize");
        let parsed: RetentionPolicy = serde_json::from_str(&json).expect("parse");
        assert_eq!(policy, parsed);
    }
}
