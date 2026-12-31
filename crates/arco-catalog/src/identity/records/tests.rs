use std::sync::Arc;

use arco_core::IdentityStorage;
use arco_core::storage::MemoryBackend;
use arco_indexed_state::Allocation;

use super::*;

fn principal() -> Principal {
    Principal {
        id: "A.1_-".into(),
        kind: PrincipalKind::User,
        status: LifecycleState::Active,
        subject: "f".repeat(64),
    }
}

fn authority(tenant: &str) -> Authority {
    let storage = IdentityStorage::new(Arc::new(MemoryBackend::default()), tenant).unwrap();
    Authority::new(storage, Allocation::new(Uuid::now_v7(), 1))
}

#[test]
fn subject_vector_uses_scoped_domain_and_raw_utf8_lengths() {
    let acme = authority("acme");
    let digest = subject_digest(&acme, "issuer", "sub", "José\"\n").unwrap();
    assert_eq!(
        digest,
        "fbb4da5334a06bf6733ccb3e411202477c11797a1a522958bd19ba6a0599d1a9"
    );
    assert_ne!(
        digest,
        subject_digest(&authority("other"), "issuer", "sub", "José\"\n").unwrap()
    );
    assert_ne!(
        digest,
        subject_digest(&acme, "issuers", "ub", "José\"\n").unwrap()
    );
    assert_ne!(
        digest,
        subject_digest(&acme, "issuer", "email", "José\"\n").unwrap()
    );
    assert!(subject_digest(&acme, "", "sub", "user").is_err());
    assert!(subject_digest(&acme, "issuer", "", "user").is_err());
    assert!(subject_digest(&acme, "issuer", "sub", "").is_err());
}

#[test]
fn final_encodings_fit_inline_at_their_limits() {
    let principal = Principal {
        id: "P".repeat(64),
        kind: PrincipalKind::ServicePrincipal,
        status: LifecycleState::Disabled,
        ..principal()
    };
    let bytes = principal.encode().unwrap();
    assert_eq!(bytes.len(), 209);
    assert_eq!(Principal::decode(&bytes).unwrap(), principal);

    let subject = Subject {
        issuer: "\"".repeat(256),
        claim: "\\".repeat(32),
        subject: "\n".repeat(256),
        principal: principal.id.clone(),
    };
    let bytes = subject.encode().unwrap();
    assert_eq!(bytes.len(), 1216);
    assert!(Subject::decode(&bytes).unwrap() == subject);

    let administrators = Administrators {
        principals: ('a'..='h')
            .map(|letter| letter.to_string().repeat(64))
            .collect(),
    };
    let bytes = administrators.encode().unwrap();
    assert_eq!(bytes.len(), 564);
    assert_eq!(Administrators::decode(&bytes).unwrap(), administrators);

    let metastore = Metastore {
        id: "a".repeat(128),
        operation_id: Uuid::new_v4(),
    };
    let bytes = metastore.encode().unwrap();
    assert_eq!(bytes.len(), 203);
    assert_eq!(Metastore::decode(&bytes).unwrap(), metastore);

    let change = Change {
        change: ChangeKind::Disable,
        principal: principal.id,
        state: ChangeState::Pending,
        cursor: Some(metastore.id),
    };
    let bytes = change.encode().unwrap();
    assert_eq!(bytes.len(), 269);
    assert_eq!(Change::decode(&bytes).unwrap(), change);
    let complete = Change {
        state: ChangeState::Complete,
        ..change
    };
    let bytes = complete.encode().unwrap();
    assert_eq!(bytes.len(), 270);
    assert_eq!(Change::decode(&bytes).unwrap(), complete);
    assert!(change_key(9, 255) < change_key(10, 0));
}

#[test]
fn field_limits_apply_after_escaping_even_in_small_rows() {
    let subject = Subject {
        issuer: "issuer".into(),
        claim: "sub".into(),
        subject: "user".into(),
        principal: "p".into(),
    };
    for rejected in [
        Subject {
            issuer: "\\".repeat(257),
            ..subject.clone()
        },
        Subject {
            claim: "\"".repeat(33),
            ..subject.clone()
        },
        Subject {
            subject: "\0".repeat(86),
            ..subject.clone()
        },
        Subject {
            subject: "é".repeat(257),
            ..subject.clone()
        },
        Subject {
            principal: "a".repeat(65),
            ..subject
        },
    ] {
        assert!(rejected.encode().is_err());
    }
}

#[test]
fn invalid_kinds_ids_digests_and_sets_are_rejected() {
    for kind in [PrincipalKind::Group, PrincipalKind::ExternalSubject] {
        assert!(
            Principal {
                kind,
                ..principal()
            }
            .encode()
            .is_err()
        );
    }
    assert!(
        Principal {
            status: LifecycleState::Deleted,
            ..principal()
        }
        .encode()
        .is_err()
    );
    for id in ["", "a/b", "a:b", "ñ", &"x".repeat(65)] {
        assert!(
            Principal {
                id: id.into(),
                ..principal()
            }
            .encode()
            .is_err()
        );
    }
    for subject in [
        "a".repeat(63),
        "A".repeat(64),
        "g".repeat(64),
        "a".repeat(65),
    ] {
        assert!(
            Principal {
                subject,
                ..principal()
            }
            .encode()
            .is_err()
        );
    }
    for principals in [
        Vec::new(),
        vec!["p".into(), "p".into()],
        (1..=9).map(|n| n.to_string()).collect(),
        vec!["/".into()],
    ] {
        assert!(Administrators { principals }.encode().is_err());
    }
    for (id, operation_id) in [
        (String::new(), Uuid::new_v4()),
        ("a".repeat(129), Uuid::new_v4()),
        ("a/b".to_owned(), Uuid::new_v4()),
        ("m".to_owned(), Uuid::nil()),
    ] {
        assert!(Metastore { id, operation_id }.encode().is_err());
    }
}

#[test]
fn v1_requires_explicit_fields_and_canonical_bytes() {
    let good =
        br#"{"version":1,"change":"disable","principal":"p","state":"pending","cursor":null}"#;
    let change = Change::decode(good).unwrap();
    assert_eq!(change.encode().unwrap(), good);
    for invalid in [
        r#"{"version":1,"change":"disable","principal":"p","state":"pending"}"#,
        r#"{"version":1,"change":"disable","principal":"p","state":"done","cursor":null}"#,
        r#"{"version":1,"change":"disable","principal":"p","state":"pending","cursor":"a/b"}"#,
    ] {
        assert!(Change::decode(invalid.as_bytes()).is_err());
    }
    for invalid in [
        r#"{"principals":["p"]}"#,
        r#"{"version":2,"principals":["p"]}"#,
        r#"{"version":1,"principals":["p"],"extra":true}"#,
        r#"{"version":1,"principals":["p"],"principals":["q"]}"#,
        r#"{"principals":["p"],"version":1}"#,
        r#"{"version":1,"principals":["\u0070"]}"#,
        r#"{"version":1, "principals":["p"]}"#,
        r#"{"version":1,"principals":["p"]} "#,
    ] {
        assert!(Administrators::decode(invalid.as_bytes()).is_err());
    }
    assert!(Subject::decode(&[0; 1217]).is_err());
}
