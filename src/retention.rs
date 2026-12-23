use rusqlite::{TransactionBehavior, params};

use crate::{MemoryError, MemoryStore, require_id, storage_error, uuid_v7, validate_text};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS retention_conditions (
    key TEXT PRIMARY KEY NOT NULL,
    closed_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS source_retention (
    source_id TEXT PRIMARY KEY NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    until_ms INTEGER,
    condition_key TEXT,
    erase INTEGER NOT NULL CHECK (erase IN (0, 1)),
    applied_at_ms INTEGER,
    CHECK ((until_ms IS NULL) != (condition_key IS NULL))
);";

#[derive(uniffi::Enum)]
pub enum Retention {
    Permanent,
    UntilTime { at_ms: i64, erase: bool },
    UntilConditionCloses { key: String, erase: bool },
}

#[uniffi::export]
impl MemoryStore {
    pub fn set_source_retention(
        &self,
        source_id: String,
        rule: Retention,
    ) -> Result<(), MemoryError> {
        let limits = match rule {
            Retention::Permanent => None,
            Retention::UntilTime { at_ms, erase } => Some((Some(at_ms), None, erase)),
            Retention::UntilConditionCloses { key, erase } => {
                validate_text("retention condition", &key, 256)?;
                Some((None, Some(key), erase))
            }
        };
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        require_id(&transaction, "sources", &source_id)?;
        transaction
            .execute(
                "DELETE FROM source_retention WHERE source_id = ?1",
                [&source_id],
            )
            .map_err(storage_error)?;
        let archive_at = if let Some((at_ms, condition, erase)) = limits {
            transaction.execute(
                "INSERT INTO source_retention (source_id, until_ms, condition_key, erase) VALUES (?1, ?2, ?3, ?4)",
                params![source_id, at_ms, condition, erase],
            ).map_err(storage_error)?;
            at_ms
        } else {
            None
        };
        transaction.execute(
            "INSERT INTO capture_metadata (source_id, kind, archive_at_ms) VALUES (?1, 'source', ?2)
             ON CONFLICT(source_id) DO UPDATE SET archive_at_ms = excluded.archive_at_ms",
            params![source_id, archive_at],
        ).map_err(storage_error)?;
        transaction.commit().map_err(storage_error)
    }

    pub fn close_retention_condition(&self, key: String, at_ms: i64) -> Result<(), MemoryError> {
        validate_text("retention condition", &key, 256)?;
        self.lock()?
            .execute(
                "INSERT INTO retention_conditions VALUES (?1, ?2) ON CONFLICT(key) DO NOTHING",
                params![key, at_ms],
            )
            .map_err(storage_error)?;
        Ok(())
    }

    pub fn advance_retention(&self, at_ms: i64) -> Result<u64, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let ready = {
            let mut query = transaction.prepare(
                "SELECT rule.source_id, rule.erase, COALESCE(rule.until_ms, condition.closed_at_ms)
                 FROM source_retention AS rule LEFT JOIN retention_conditions AS condition
                     ON condition.key = rule.condition_key
                 WHERE rule.applied_at_ms IS NULL
                   AND COALESCE(rule.until_ms, condition.closed_at_ms) <= ?1",
            ).map_err(storage_error)?;
            query
                .query_map([at_ms], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })
                .map_err(storage_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(storage_error)?
        };
        let erase_request = if ready.iter().any(|(_, erase, _)| *erase) {
            let id = uuid_v7(&transaction)?;
            transaction
                .execute(
                    "INSERT INTO forget_requests (id, undo_until_ms) VALUES (?1, ?2)",
                    params![id, at_ms],
                )
                .map_err(storage_error)?;
            Some(id)
        } else {
            None
        };
        for (source, erase, due) in &ready {
            transaction
                .execute(
                    "UPDATE capture_metadata SET archive_at_ms = ?2 WHERE source_id = ?1",
                    params![source, due],
                )
                .map_err(storage_error)?;
            if *erase {
                transaction
                    .execute(
                        "INSERT INTO forget_targets (request_id, record_id) VALUES (?1, ?2)",
                        params![erase_request, source],
                    )
                    .map_err(storage_error)?;
            }
            transaction
                .execute(
                    "UPDATE source_retention SET applied_at_ms = ?2 WHERE source_id = ?1",
                    params![source, at_ms],
                )
                .map_err(storage_error)?;
        }
        transaction.commit().map_err(storage_error)?;
        Ok(ready.len() as u64)
    }
}
