use rusqlite::{TransactionBehavior, params};

use crate::{
    MemoryError, MemoryStore, fts_match_query, insert_source, now_ms, storage_error,
    validate_limit, validate_text,
};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS source_sensitivity (
    source_id TEXT PRIMARY KEY NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    level INTEGER NOT NULL CHECK (level BETWEEN 0 AND 2)
);
CREATE TABLE IF NOT EXISTS briefing_disclosures (
    request_id TEXT NOT NULL,
    recipient TEXT NOT NULL,
    source_id TEXT NOT NULL,
    prepared_at_ms INTEGER NOT NULL,
    PRIMARY KEY (request_id, recipient, source_id)
);
CREATE VIEW IF NOT EXISTS sensitive_sources AS
    WITH RECURSIVE levels(source_id, level) AS (
        SELECT source_id, level FROM source_sensitivity
        UNION SELECT output_id, level FROM source_derivation JOIN levels ON input_id = levels.source_id
    ) SELECT source_id, MAX(level) AS level FROM levels GROUP BY source_id;";

#[derive(uniffi::Enum)]
pub enum Sensitivity {
    Normal,
    Personal,
    Secret,
}

#[derive(uniffi::Enum)]
pub enum BriefingConsumer {
    LocalModel,
    External {
        request_id: String,
        recipient: String,
    },
}

#[derive(uniffi::Record)]
pub struct BriefingSource {
    pub id: String,
    pub content: String,
}

#[derive(uniffi::Record)]
pub struct BriefingDisclosure {
    pub request_id: String,
    pub recipient: String,
    pub prepared_at_ms: i64,
}

#[uniffi::export]
impl MemoryStore {
    pub fn record_classified_source(
        &self,
        content: String,
        channel: String,
        sensitivity: Sensitivity,
        occurred_at_ms: Option<i64>,
    ) -> Result<String, MemoryError> {
        validate_text("content", &content, 1_000_000)?;
        validate_text("channel", &channel, 128)?;
        let level = match sensitivity {
            Sensitivity::Normal => 0,
            Sensitivity::Personal => 1,
            Sensitivity::Secret => 2,
        };
        let mut connection = self.lock()?;
        let transaction = connection.transaction().map_err(storage_error)?;
        let id = insert_source(&transaction, &content, &channel, None, occurred_at_ms)?;
        transaction
            .execute(
                "INSERT INTO source_sensitivity (source_id, level) VALUES (?1, ?2)",
                params![id, level],
            )
            .map_err(storage_error)?;
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }

    pub fn prepare_briefing(
        &self,
        query: String,
        recipient: BriefingConsumer,
        limit: u32,
        byte_budget: u32,
    ) -> Result<Vec<BriefingSource>, MemoryError> {
        validate_text("query", &query, 1_000)?;
        validate_limit(limit)?;
        if byte_budget == 0 || byte_budget > 1_000_000 {
            return Err(MemoryError::InvalidInput(
                "briefing byte budget must be between 1 and 1000000".into(),
            ));
        }
        let match_query = fts_match_query(&query)?;
        let max_level = match &recipient {
            BriefingConsumer::LocalModel => 1,
            BriefingConsumer::External {
                request_id,
                recipient,
            } => {
                validate_text("request id", request_id, 256)?;
                validate_text("recipient", recipient, 256)?;
                0
            }
        };
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let mut remaining = byte_budget as usize;
        let mut briefing = Vec::new();
        {
            let mut query = transaction.prepare(
                "SELECT source.id, source.content
                 FROM memory_search AS search JOIN visible_sources AS source ON source.id = search.record_id
                 LEFT JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
                 WHERE memory_search MATCH ?1 AND search.record_kind = 'source'
                   AND COALESCE(sensitivity.level, 0) <= ?2
                   AND length(CAST(source.content AS BLOB)) <= ?3
                 ORDER BY rank, source.recorded_at_ms DESC, source.id LIMIT ?4",
            ).map_err(storage_error)?;
            let rows = query
                .query_map(params![match_query, max_level, byte_budget, limit], |row| {
                    Ok(BriefingSource {
                        id: row.get(0)?,
                        content: row.get(1)?,
                    })
                })
                .map_err(storage_error)?;
            for result in rows {
                let source = result.map_err(storage_error)?;
                if source.content.len() <= remaining {
                    remaining -= source.content.len();
                    briefing.push(source);
                }
            }
        }
        if let BriefingConsumer::External {
            request_id,
            recipient,
        } = recipient
        {
            let prepared_at_ms = now_ms()?;
            for source in &briefing {
                transaction.execute(
                    "INSERT OR IGNORE INTO briefing_disclosures
                     WITH RECURSIVE inputs(id) AS (
                         SELECT ?3
                         UNION SELECT input_id FROM source_derivation JOIN inputs ON output_id = inputs.id
                     ) SELECT ?1, ?2, id, ?4 FROM inputs",
                    params![request_id, recipient, source.id, prepared_at_ms],
                ).map_err(storage_error)?;
            }
        }
        transaction.commit().map_err(storage_error)?;
        Ok(briefing)
    }

    pub fn possible_disclosures(
        &self,
        source_id: String,
        limit: u32,
    ) -> Result<Vec<BriefingDisclosure>, MemoryError> {
        validate_limit(limit)?;
        let connection = self.lock()?;
        let mut query = connection
            .prepare(
                "SELECT request_id, recipient, prepared_at_ms FROM briefing_disclosures
                 WHERE source_id = ?1 ORDER BY prepared_at_ms DESC, request_id, recipient LIMIT ?2",
            )
            .map_err(storage_error)?;
        query
            .query_map(params![source_id, limit], |row| {
                Ok(BriefingDisclosure {
                    request_id: row.get(0)?,
                    recipient: row.get(1)?,
                    prepared_at_ms: row.get(2)?,
                })
            })
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ForgetTarget;

    #[test]
    fn model_briefings_enforce_sensitivity_and_trace_derived_disclosures() {
        let store = MemoryStore::open(":memory:".into()).unwrap();
        let normal = store
            .record_classified_source(
                "Conference notes".into(),
                "chat".into(),
                Sensitivity::Normal,
                None,
            )
            .unwrap();
        let personal = store
            .record_classified_source(
                "Conference contact".into(),
                "chat".into(),
                Sensitivity::Personal,
                None,
            )
            .unwrap();
        let secret = store
            .record_classified_source(
                "Conference private code".into(),
                "chat".into(),
                Sensitivity::Secret,
                None,
            )
            .unwrap();
        let summary = store
            .record_summary("Conference recap".into(), vec![normal.clone()], None)
            .unwrap();
        let secret_summary = store
            .record_summary(
                "Conference private recap".into(),
                vec![secret.clone()],
                None,
            )
            .unwrap();
        let local = store
            .prepare_briefing("Conference".into(), BriefingConsumer::LocalModel, 10, 1000)
            .unwrap();
        assert_eq!(local.len(), 3);
        assert!(local.iter().any(|entry| entry.id == personal));
        assert!(
            local
                .iter()
                .all(|entry| entry.id != secret && entry.id != secret_summary)
        );
        let external = store
            .prepare_briefing(
                "recap".into(),
                BriefingConsumer::External {
                    request_id: "outbound-1".into(),
                    recipient: "remote model".into(),
                },
                10,
                1000,
            )
            .unwrap();
        assert_eq!(external.len(), 1);
        assert_eq!(external[0].id, summary);

        let receipt = store
            .forget(ForgetTarget::Source { id: normal.clone() })
            .unwrap();
        store.erase_forgotten(Some(receipt.id)).unwrap();
        let disclosures = store.possible_disclosures(normal, 10).unwrap();
        assert_eq!(disclosures.len(), 1);
        assert_eq!(disclosures[0].request_id, "outbound-1");
    }
}
