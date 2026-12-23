use rusqlite::{OptionalExtension, TransactionBehavior, params};

use crate::{MemoryError, MemoryStore, now_ms, storage_error, uuid_v7};

const UNDO_MS: i64 = 24 * 60 * 60 * 1_000;

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS forget_requests (
    id TEXT PRIMARY KEY NOT NULL,
    undo_until_ms INTEGER NOT NULL,
    undone_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS erased_requests (
    id TEXT PRIMARY KEY NOT NULL REFERENCES forget_requests(id)
);
CREATE TABLE IF NOT EXISTS forget_targets (
    request_id TEXT NOT NULL REFERENCES forget_requests(id),
    record_id TEXT NOT NULL,
    PRIMARY KEY (request_id, record_id)
);
CREATE INDEX IF NOT EXISTS forget_targets_record ON forget_targets(record_id);
CREATE TABLE IF NOT EXISTS source_derivation (
    output_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    input_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    PRIMARY KEY (output_id, input_id)
);
CREATE INDEX IF NOT EXISTS source_derivation_input ON source_derivation(input_id);
CREATE VIEW IF NOT EXISTS memory_dependents AS
    SELECT output_id AS output, input_id AS input FROM source_derivation
    UNION ALL SELECT id, source_id FROM extracted_entities;
CREATE VIEW IF NOT EXISTS hidden_records AS
    WITH RECURSIVE hidden(id) AS (
        SELECT targets.record_id FROM forget_targets AS targets
        JOIN forget_requests AS requests ON requests.id = targets.request_id
        WHERE requests.undone_at_ms IS NULL
        UNION SELECT output FROM memory_dependents JOIN hidden ON input = hidden.id
    ) SELECT id AS record_id FROM hidden;
CREATE VIEW IF NOT EXISTS visible_sources AS
    SELECT * FROM sources WHERE NOT EXISTS (
        SELECT 1 FROM hidden_records WHERE record_id = sources.id
    );
CREATE VIEW IF NOT EXISTS visible_entities AS
    SELECT * FROM entities WHERE NOT EXISTS (
        SELECT 1 FROM hidden_records WHERE record_id = entities.id
    );
CREATE VIEW IF NOT EXISTS visible_statements AS
    SELECT claim.id, claim.subject_id, claim.property, claim.value_text, claim.value_entity_id,
           evidence.source_id, claim.confidence, claim.recorded_at_ms, claim.valid_from_ms
    FROM statements AS claim
    JOIN statement_evidence AS evidence
        ON evidence.statement_id = claim.id AND evidence.source_id = (
            SELECT COALESCE(
                MIN(CASE WHEN candidate.source_id = claim.source_id THEN candidate.source_id END),
                MIN(candidate.source_id)
            )
            FROM statement_evidence AS candidate
            JOIN visible_sources AS source ON source.id = candidate.source_id
            WHERE candidate.statement_id = claim.id
        )
    JOIN visible_entities AS subject ON subject.id = claim.subject_id
    LEFT JOIN visible_entities AS object ON object.id = claim.value_entity_id
    WHERE (claim.value_entity_id IS NULL OR object.id IS NOT NULL)
      AND NOT EXISTS (SELECT 1 FROM hidden_records WHERE record_id = claim.id);";

#[derive(uniffi::Enum)]
pub enum ForgetTarget {
    Statement { id: String },
    Source { id: String },
    Entity { id: String },
    Topic { id: String },
    TimeRange { start_ms: i64, end_ms: i64 },
}

#[derive(uniffi::Record)]
pub struct ForgetReceipt {
    pub id: String,
    pub undo_until_ms: i64,
}

#[uniffi::export]
impl MemoryStore {
    pub fn forget(&self, target: ForgetTarget) -> Result<ForgetReceipt, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let id = uuid_v7(&transaction)?;
        let undo_until_ms = now_ms()? + UNDO_MS;
        if let ForgetTarget::Topic { id } = &target {
            let topic: bool = transaction
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM visible_entities WHERE id = ?1 AND kind = 'topic')",
                    [id],
                    |row| row.get(0),
                )
                .map_err(storage_error)?;
            if !topic {
                return Err(MemoryError::NotFound("topic entity is unavailable".into()));
            }
        }
        transaction
            .execute(
                "INSERT INTO forget_requests (id, undo_until_ms) VALUES (?1, ?2)",
                params![id, undo_until_ms],
            )
            .map_err(storage_error)?;
        let affected = match target {
            ForgetTarget::Statement { id: record } => transaction.execute(
                "INSERT INTO forget_targets SELECT ?1, id FROM statements WHERE id = ?2",
                params![id, record],
            ),
            ForgetTarget::Source { id: record } => transaction.execute(
                "INSERT INTO forget_targets SELECT ?1, id FROM sources WHERE id = ?2",
                params![id, record],
            ),
            ForgetTarget::Entity { id: record } | ForgetTarget::Topic { id: record } => transaction
                .execute(
                    &format!("INSERT INTO forget_targets {}
                 SELECT ?2, entities.id FROM entities JOIN identities ON identities.id = entities.id
                 UNION
                 SELECT ?2, evidence.source_id FROM statements AS claim
                 JOIN statement_evidence AS evidence ON evidence.statement_id = claim.id
                 WHERE claim.subject_id IN (SELECT id FROM identities) OR claim.value_entity_id IN (SELECT id FROM identities)
                 UNION SELECT ?2, source_id FROM source_context_details WHERE place_id IN (SELECT id FROM identities)",
                 crate::identity::GROUP_CTE),
                    params![record, id],
                ),
            ForgetTarget::TimeRange { start_ms, end_ms } if start_ms <= end_ms => transaction
                .execute(
                    "INSERT INTO forget_targets
                 SELECT ?1, source.id FROM sources AS source
                 LEFT JOIN source_context_details AS details ON details.source_id = source.id
                 WHERE (CASE
                     WHEN details.end_ms IS NOT NULL THEN details.end_ms > ?2
                     WHEN details.precision = 'range' THEN 1
                     ELSE COALESCE(source.occurred_at_ms, source.recorded_at_ms) >= ?2 END)
                   AND (CASE WHEN details.precision = 'range' AND source.occurred_at_ms IS NULL THEN 1
                     ELSE COALESCE(source.occurred_at_ms, source.recorded_at_ms) <= ?3 END)",
                    params![id, start_ms, end_ms],
                ),
            ForgetTarget::TimeRange { .. } => {
                return Err(MemoryError::InvalidInput(
                    "forget range starts after it ends".into(),
                ));
            }
        }
        .map_err(storage_error)?;
        if affected == 0 {
            return Err(MemoryError::NotFound(
                "no records match the forget target".into(),
            ));
        }
        transaction.commit().map_err(storage_error)?;
        Ok(ForgetReceipt { id, undo_until_ms })
    }

    pub fn undo_forget(&self, id: String) -> Result<(), MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let (deadline, undone) = transaction
            .query_row(
                "SELECT undo_until_ms, undone_at_ms FROM forget_requests
                 WHERE id = ?1 AND NOT EXISTS (SELECT 1 FROM erased_requests WHERE id = ?1)",
                [&id],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
            )
            .optional()
            .map_err(storage_error)?
            .ok_or_else(|| MemoryError::NotFound(format!("forget request {id}")))?;
        if undone.is_some() {
            return Ok(());
        }
        let now = now_ms()?;
        if now >= deadline {
            return Err(MemoryError::InvalidInput(
                "the undo period has expired".into(),
            ));
        }
        transaction
            .execute(
                "UPDATE forget_requests SET undone_at_ms = ?2 WHERE id = ?1",
                params![id, now],
            )
            .map_err(storage_error)?;
        transaction.commit().map_err(storage_error)
    }

    pub fn erase_forgotten(&self, immediate_request: Option<String>) -> Result<u64, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        transaction
            .execute_batch(
                "CREATE TEMP TABLE IF NOT EXISTS erase_requests (id TEXT PRIMARY KEY NOT NULL);
             CREATE TEMP TABLE IF NOT EXISTS erase_records (id TEXT PRIMARY KEY NOT NULL);",
            )
            .map_err(storage_error)?;
        let now = now_ms()?;
        let selected = match immediate_request {
            Some(id) => transaction
                .execute(
                    "INSERT INTO erase_requests SELECT id FROM forget_requests
                 WHERE id = ?1 AND undone_at_ms IS NULL",
                    [id],
                )
                .map_err(storage_error)
                .and_then(|count| {
                    if count == 0 {
                        Err(MemoryError::NotFound(
                            "no active forget request with that ID".into(),
                        ))
                    } else {
                        Ok(count)
                    }
                })?,
            None => transaction
                .execute(
                    "INSERT INTO erase_requests SELECT id FROM forget_requests
                 WHERE undo_until_ms <= ?1 AND undone_at_ms IS NULL
                   AND NOT EXISTS (SELECT 1 FROM erased_requests WHERE id = forget_requests.id)",
                    [now],
                )
                .map_err(storage_error)?,
        };
        if selected == 0 {
            return Ok(0);
        }

        transaction
            .execute_batch(
                "INSERT INTO erase_records
             SELECT DISTINCT record_id FROM forget_targets
             WHERE request_id IN (SELECT id FROM erase_requests)
               AND (EXISTS (SELECT 1 FROM sources WHERE id = record_id)
                 OR EXISTS (SELECT 1 FROM entities WHERE id = record_id)
                 OR EXISTS (SELECT 1 FROM statements WHERE id = record_id));
             INSERT OR IGNORE INTO erase_records
             WITH RECURSIVE dependent(id) AS (
                 SELECT id FROM erase_records
                 UNION SELECT output FROM memory_dependents JOIN dependent ON input = dependent.id
             ) SELECT id FROM dependent;
             INSERT OR IGNORE INTO erase_records
             SELECT id FROM statements AS claim
             WHERE subject_id IN (SELECT id FROM erase_records)
                OR value_entity_id IN (SELECT id FROM erase_records)
                OR NOT EXISTS (
                    SELECT 1 FROM statement_evidence AS evidence
                    WHERE evidence.statement_id = claim.id
                      AND evidence.source_id NOT IN (SELECT id FROM erase_records)
                );
             DELETE FROM memory_search WHERE record_id IN (SELECT id FROM erase_records);
             DELETE FROM statement_corrections WHERE statement_id IN (SELECT id FROM erase_records);
             DELETE FROM statements WHERE id IN (SELECT id FROM erase_records);
             UPDATE statements AS claim SET source_id = (
                 SELECT MIN(source_id) FROM statement_evidence
                 WHERE statement_id = claim.id AND source_id NOT IN (SELECT id FROM erase_records)
             ) WHERE source_id IN (SELECT id FROM erase_records);
             INSERT OR IGNORE INTO forgotten_fingerprints
                 SELECT fingerprint FROM source_fingerprints WHERE source_id IN (SELECT id FROM erase_records);
             DELETE FROM sources WHERE id IN (SELECT id FROM erase_records);
             DELETE FROM entities WHERE id IN (SELECT id FROM erase_records);
             INSERT OR IGNORE INTO erased_requests SELECT id FROM erase_requests;",
            )
            .map_err(storage_error)?;
        let count = transaction
            .query_row("SELECT COUNT(*) FROM erase_records", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(storage_error)?;
        transaction
            .execute_batch("DELETE FROM erase_records; DELETE FROM erase_requests;")
            .map_err(storage_error)?;
        transaction.commit().map_err(storage_error)?;
        Ok(count as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StatementInput;

    #[test]
    fn forgetting_hides_linked_evidence_and_overlapping_requests_undo_independently() {
        let store = MemoryStore::open(":memory:".into()).unwrap();
        let source = store
            .record_source("Sam was in Oslo".into(), "chat".into(), None, Some(100))
            .unwrap();
        let sam = store.record_entity("person".into(), "Sam".into()).unwrap();
        let oslo = store.record_entity("place".into(), "Oslo".into()).unwrap();
        let claim = store
            .assert_statement(StatementInput {
                subject_id: sam.clone(),
                property: "visited".into(),
                value_text: None,
                value_entity_id: Some(oslo.clone()),
                source_id: source.clone(),
                confidence: 1.0,
                valid_from_ms: Some(100),
            })
            .unwrap();
        let other = store
            .record_source("A different visit".into(), "chat".into(), None, Some(200))
            .unwrap();
        let entity = store
            .forget(ForgetTarget::Entity { id: sam.clone() })
            .unwrap();
        let date = store
            .forget(ForgetTarget::TimeRange {
                start_ms: 100,
                end_ms: 100,
            })
            .unwrap();
        assert!(store.recall("Sam".into(), 10).unwrap().is_empty());
        assert!(store.entity_profile(oslo.clone(), 10).unwrap().is_empty());
        assert_eq!(store.timeline(None, None, 1).unwrap()[0].record_id, other);

        store.undo_forget(entity.id).unwrap();
        assert!(store.entity_profile(sam.clone(), 10).unwrap().is_empty());
        store.undo_forget(date.id).unwrap();
        let profile = store.entity_profile(sam, 10).unwrap();
        assert_eq!(profile[0].record_id, claim);
        assert_eq!(profile[0].source_id.as_deref(), Some(source.as_str()));
    }

    #[test]
    fn erasure_removes_lost_evidence_from_storage_and_keeps_independent_claims() {
        let store = MemoryStore::open(":memory:".into()).unwrap();
        let first = store
            .record_source("First corroboration".into(), "chat".into(), None, None)
            .unwrap();
        let second = store
            .record_source("Second corroboration".into(), "chat".into(), None, None)
            .unwrap();
        let sam = store.record_entity("person".into(), "Sam".into()).unwrap();
        let claim = |value: &str| {
            store
                .assert_statement(StatementInput {
                    subject_id: sam.clone(),
                    property: "likes".into(),
                    value_text: Some(value.into()),
                    value_entity_id: None,
                    source_id: first.clone(),
                    confidence: 1.0,
                    valid_from_ms: None,
                })
                .unwrap()
        };
        let supported = claim("robotics");
        let only_first = claim("trains");
        store
            .add_statement_evidence(supported.clone(), second.clone())
            .unwrap();
        let summary = store
            .record_summary("Personal daily recap".into(), vec![first.clone()], None)
            .unwrap();
        let receipt = store
            .forget(ForgetTarget::Source { id: first.clone() })
            .unwrap();
        assert_eq!(store.erase_forgotten(None).unwrap(), 0);
        assert!(store.recall("recap".into(), 10).unwrap().is_empty());
        assert_eq!(store.erase_forgotten(Some(receipt.id.clone())).unwrap(), 3);
        assert!(store.undo_forget(receipt.id).is_err());
        assert!(store.recall("trains".into(), 10).unwrap().is_empty());
        let profile = store.entity_profile(sam, 10).unwrap();
        assert_eq!(profile.len(), 1);
        assert_eq!(profile[0].record_id, supported);
        assert_eq!(profile[0].source_id.as_deref(), Some(second.as_str()));
        let connection = store.lock().unwrap();
        for id in [first, only_first, summary] {
            let indexed: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM memory_search WHERE record_id = ?1",
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(indexed, 0);
        }
    }
}
