use lorespan::{
    BriefingConsumer, CaptureAdmission, CaptureInput, EntityCandidate, ExtractedClaim,
    ExtractedValue, ForgetTarget, MemoryError, MemoryStore, QueryEmbedding, Retention, Sensitivity,
    SourceKind, StatementInput,
};

fn input(key: &str, content: &str, sensitivity: Sensitivity) -> CaptureInput {
    CaptureInput {
        event_id: key.into(),
        content: content.into(),
        kind: SourceKind::Message,
        channel: "chat".into(),
        actor_id: Some("user".into()),
        thread_id: Some("conversation".into()),
        device_id: Some("desktop".into()),
        sensitivity,
        occurred_at_ms: Some(12_000),
        archive_at_ms: None,
        extract: true,
    }
}

#[test]
fn capture_feeds_model_safe_jobs_and_rebuilds_summaries_after_erasure() {
    let store = MemoryStore::open(":memory:".into()).unwrap();
    let source = store
        .capture(input("turn-1", "Sam likes robotics", Sensitivity::Personal))
        .unwrap();
    let another = store
        .capture(input(
            "turn-2",
            "The venue is downtown",
            Sensitivity::Normal,
        ))
        .unwrap();
    let secret = store
        .capture(input("turn-3", "Sensitive passphrase", Sensitivity::Secret))
        .unwrap();
    assert_eq!(
        store
            .capture(input("turn-1", "Sam likes robotics", Sensitivity::Personal))
            .unwrap(),
        source
    );

    let ready = store.pending_extractions(10).unwrap();
    assert_eq!(ready.len(), 2);
    assert!(ready.iter().all(|job| job.id != secret));
    let claim = || ExtractedClaim {
        subject: EntityCandidate {
            kind: "person".into(),
            name: "Sam".into(),
        },
        property: "likes".into(),
        value: ExtractedValue::Text {
            content: "robotics".into(),
        },
        confidence: 0.9,
        valid_from_ms: None,
    };
    assert!(
        store
            .complete_extraction(source.clone(), "local/model".into(), vec![claim()])
            .unwrap()
    );
    assert!(
        !store
            .complete_extraction(source.clone(), "local/model".into(), vec![claim()])
            .unwrap()
    );
    assert_eq!(
        store
            .recall("robotics".into(), 10)
            .unwrap()
            .iter()
            .filter(|hit| hit.record_kind == "statement")
            .count(),
        1
    );
    assert_eq!(
        store
            .recent_thread("conversation".into(), 10)
            .unwrap()
            .len(),
        2
    );

    let completed = store.pending_daily_summary(86_400_000, 10).unwrap();
    assert_eq!(completed.len(), 2);
    let summary = store
        .complete_daily_summary(
            "Daily recap".into(),
            completed.into_iter().map(|record| record.id).collect(),
            0,
        )
        .unwrap();
    assert!(
        store
            .pending_daily_summary(86_400_000, 10)
            .unwrap()
            .is_empty()
    );
    let receipt = store
        .forget(ForgetTarget::Source { id: source.clone() })
        .unwrap();
    assert!(store.source(summary.clone()).is_err());
    assert!(store.recall("Sam".into(), 10).unwrap().is_empty());
    store.erase_forgotten(Some(receipt.id)).unwrap();
    assert!(store.source(summary).is_err());
    assert_eq!(
        store.pending_daily_summary(86_400_000, 10).unwrap()[0].id,
        another
    );
    assert_eq!(
        store
            .capture(input("turn-1", "Sam likes robotics", Sensitivity::Personal))
            .unwrap(),
        source
    );
    assert!(store.source(source).is_err());
}

#[test]
fn hybrid_model_briefing_can_find_semantic_match_without_exposing_personal_to_external() {
    let store = MemoryStore::open(":memory:".into()).unwrap();
    let normal = store
        .capture(input("normal", "motorcar", Sensitivity::Normal))
        .unwrap();
    let personal = store
        .capture(input(
            "personal",
            "personal automobile",
            Sensitivity::Personal,
        ))
        .unwrap();
    let secret = store
        .capture(input("secret", "private car", Sensitivity::Secret))
        .unwrap();
    let embedding = || QueryEmbedding {
        model: "fixture".into(),
        values: vec![1.0, 0.1],
    };
    assert!(store.index_embedding(normal.clone(), embedding()).unwrap());
    assert!(
        store
            .index_embedding(personal.clone(), embedding())
            .unwrap()
    );
    assert!(!store.index_embedding(secret, embedding()).unwrap());
    let local = store
        .ranked_briefing(
            "transportation".into(),
            BriefingConsumer::LocalModel,
            5,
            200,
            Some(embedding()),
        )
        .unwrap();
    assert_eq!(local.len(), 2);
    let external = store
        .ranked_briefing(
            "transportation".into(),
            BriefingConsumer::External {
                request_id: "export-1".into(),
                recipient: "test consumer".into(),
            },
            5,
            200,
            Some(embedding()),
        )
        .unwrap();
    assert_eq!(external.len(), 1);
    assert_eq!(external[0].id, normal);
}

#[test]
fn identity_is_a_reversible_view_and_hidden_evidence_cannot_join_profiles() {
    let store = MemoryStore::open(":memory:".into()).unwrap();
    let person = store
        .record_entity("person".into(), "Sam Reader".into())
        .unwrap();
    let alias = store
        .record_entity("person".into(), "S. Reader".into())
        .unwrap();
    let claim_source = store
        .capture(input("claim", "design notes", Sensitivity::Normal))
        .unwrap();
    let link_source = store
        .capture(input(
            "link",
            "identity confirmation",
            Sensitivity::Personal,
        ))
        .unwrap();
    let claim = store
        .assert_statement(StatementInput {
            subject_id: alias.clone(),
            property: "writes".into(),
            value_text: Some("design notes".into()),
            value_entity_id: None,
            source_id: claim_source.clone(),
            confidence: 1.0,
            valid_from_ms: None,
        })
        .unwrap();
    let link = store
        .suggest_same_entity(person.clone(), alias.clone(), link_source.clone(), 0.8)
        .unwrap();
    assert!(store.entity_profile(person.clone(), 10).unwrap().is_empty());
    store.set_entity_identity(link.clone(), true).unwrap();
    assert_eq!(
        store.entity_profile(person.clone(), 10).unwrap()[0].record_id,
        claim
    );
    let receipt = store
        .forget(ForgetTarget::Source { id: link_source })
        .unwrap();
    assert!(store.entity_profile(person.clone(), 10).unwrap().is_empty());
    assert_eq!(
        store.claim_provenance(claim).unwrap().source_ids,
        [claim_source]
    );
    store.undo_forget(receipt.id).unwrap();
    assert_eq!(store.entity_profile(person.clone(), 10).unwrap().len(), 1);
    store.set_entity_identity(link, false).unwrap();
    assert!(store.entity_profile(person, 10).unwrap().is_empty());
}

#[test]
fn forgotten_fingerprint_blocks_automatic_relearning_without_blocking_a_new_user_statement() {
    let store = MemoryStore::open(":memory:".into()).unwrap();
    let admit = |key, voluntary| {
        store.capture_admitted(
            input(key, "sample to forget", Sensitivity::Personal),
            Vec::new(),
            None,
            Some(CaptureAdmission {
                fingerprint: "ae".repeat(32),
                voluntary,
            }),
        )
    };
    let source = admit("original", true).unwrap();
    let receipt = store
        .forget(ForgetTarget::Source { id: source.clone() })
        .unwrap();
    assert!(matches!(
        admit("automatic-copy", false),
        Err(MemoryError::AdmissionBlocked)
    ));
    store.erase_forgotten(Some(receipt.id)).unwrap();
    assert!(matches!(
        admit("later-automatic-copy", false),
        Err(MemoryError::AdmissionBlocked)
    ));
    let rerecorded = admit("new-user-statement", true).unwrap();
    assert_ne!(source, rerecorded);
}

#[test]
fn retention_archives_by_default_and_erases_only_when_requested() {
    let store = MemoryStore::open(":memory:".into()).unwrap();
    let archive = store
        .capture(input("a", "project notes", Sensitivity::Personal))
        .unwrap();
    let erase = store
        .capture(input("b", "temporary notes", Sensitivity::Personal))
        .unwrap();
    for (id, should_erase) in [(archive.clone(), false), (erase.clone(), true)] {
        store
            .set_source_retention(
                id,
                Retention::UntilConditionCloses {
                    key: "project-complete".into(),
                    erase: should_erase,
                },
            )
            .unwrap();
    }
    assert_eq!(store.advance_retention(10).unwrap(), 0);
    store
        .close_retention_condition("project-complete".into(), 10)
        .unwrap();
    assert_eq!(store.advance_retention(10).unwrap(), 2);
    assert_eq!(store.advance_retention(10).unwrap(), 0);
    assert!(store.recall("notes".into(), 10).unwrap().is_empty());
    assert_eq!(
        store.search("notes".into(), 10, true).unwrap()[0].record_id,
        archive
    );
    assert_eq!(store.erase_forgotten(None).unwrap(), 1);
    assert!(store.source(erase).is_err());
    assert!(store.source(archive).is_ok());
}
