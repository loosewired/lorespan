use rusqlite::{TransactionBehavior, params};

use crate::{MemoryError, MemoryStore, require_id, storage_error, uuid_v7, validate_limit};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS identity_links (
    id TEXT PRIMARY KEY NOT NULL,
    left_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    right_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    confidence REAL NOT NULL CHECK (confidence BETWEEN 0 AND 1),
    confirmed INTEGER NOT NULL CHECK (confirmed IN (0, 1)),
    CHECK (left_id < right_id),
    UNIQUE (left_id, right_id, source_id)
);
CREATE INDEX IF NOT EXISTS identity_right ON identity_links(right_id);
CREATE VIEW IF NOT EXISTS visible_identity_links AS
    SELECT link.* FROM identity_links AS link
    JOIN visible_entities AS left_entity ON left_entity.id = link.left_id
    JOIN visible_entities AS right_entity ON right_entity.id = link.right_id
    JOIN visible_sources AS evidence ON evidence.id = link.source_id;";

#[derive(uniffi::Record)]
pub struct IdentityLink {
    pub id: String,
    pub left_id: String,
    pub right_id: String,
    pub source_id: String,
    pub confidence: f64,
    pub confirmed: bool,
}

#[uniffi::export]
impl MemoryStore {
    pub fn suggest_same_entity(
        &self,
        first_id: String,
        second_id: String,
        source_id: String,
        confidence: f64,
    ) -> Result<String, MemoryError> {
        if first_id == second_id || !confidence.is_finite() || !(0.0..=1.0).contains(&confidence) {
            return Err(MemoryError::InvalidInput(
                "select two distinct entities and a confidence between 0 and 1".into(),
            ));
        }
        let (left, right) = if first_id < second_id {
            (first_id, second_id)
        } else {
            (second_id, first_id)
        };
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        require_id(&transaction, "entities", &left)?;
        require_id(&transaction, "entities", &right)?;
        require_id(&transaction, "sources", &source_id)?;
        let same_kind: bool = transaction
            .query_row(
                "SELECT left_entity.kind = right_entity.kind
             FROM entities AS left_entity, entities AS right_entity
             WHERE left_entity.id = ?1 AND right_entity.id = ?2",
                params![left, right],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        if !same_kind {
            return Err(MemoryError::InvalidInput(
                "entity identity links must connect entities of the same kind".into(),
            ));
        }
        let id = uuid_v7(&transaction)?;
        transaction.execute(
            "INSERT INTO identity_links (id, left_id, right_id, source_id, confidence, confirmed)
             VALUES (?1, ?2, ?3, ?4, ?5, 0)
             ON CONFLICT(left_id, right_id, source_id) DO NOTHING",
            params![id, left, right, source_id, confidence],
        ).map_err(storage_error)?;
        let recorded = transaction.query_row(
            "SELECT id FROM identity_links WHERE left_id = ?1 AND right_id = ?2 AND source_id = ?3",
            params![left, right, source_id],
            |row| row.get(0),
        ).map_err(storage_error)?;
        transaction.commit().map_err(storage_error)?;
        Ok(recorded)
    }

    pub fn set_entity_identity(&self, id: String, confirmed: bool) -> Result<(), MemoryError> {
        let count = self
            .lock()?
            .execute(
                "UPDATE identity_links SET confirmed = ?2
             WHERE id IN (SELECT id FROM visible_identity_links WHERE id = ?1)",
                params![id, confirmed],
            )
            .map_err(storage_error)?;
        if count == 0 {
            return Err(MemoryError::NotFound("identity link is unavailable".into()));
        }
        Ok(())
    }

    pub fn identity_links(
        &self,
        entity_id: String,
        limit: u32,
    ) -> Result<Vec<IdentityLink>, MemoryError> {
        validate_limit(limit)?;
        let connection = self.lock()?;
        require_id(&connection, "entities", &entity_id)?;
        let mut query = connection
            .prepare(
                "SELECT id, left_id, right_id, source_id, confidence, confirmed
             FROM visible_identity_links WHERE ?1 IN (left_id, right_id)
             ORDER BY confirmed DESC, confidence DESC, id LIMIT ?2",
            )
            .map_err(storage_error)?;
        query
            .query_map(params![entity_id, limit], |row| {
                Ok(IdentityLink {
                    id: row.get(0)?,
                    left_id: row.get(1)?,
                    right_id: row.get(2)?,
                    source_id: row.get(3)?,
                    confidence: row.get(4)?,
                    confirmed: row.get(5)?,
                })
            })
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)
    }
}

pub(super) const GROUP_CTE: &str = "
WITH RECURSIVE identities(id) AS (
    SELECT ?1
    UNION
    SELECT CASE WHEN link.left_id = identities.id THEN link.right_id ELSE link.left_id END
    FROM visible_identity_links AS link JOIN identities ON identities.id IN (link.left_id, link.right_id)
    WHERE link.confirmed
)";
