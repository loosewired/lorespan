use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, params};

mod briefing;
mod capture;
mod claims;
mod envelope;
mod forgetting;
mod identity;
mod retention;
mod semantic;
mod triggers;
pub use briefing::{BriefingConsumer, BriefingDisclosure, BriefingSource, Sensitivity};
pub use capture::{
    ActiveThread, CaptureAdmission, CaptureInput, CapturedSource, EntityCandidate, ExtractedClaim,
    ExtractedValue, SourceContext, SourceKind, ThreadMessage,
};
pub use claims::{
    ClaimProvenance, ClaimValue, KindDefinition, PropertyDefinition, Qualifier, TypedClaim,
    ValueKind,
};
pub use envelope::{MemoryTime, SourceDetails, TimePrecision};
pub use forgetting::{ForgetReceipt, ForgetTarget};
pub use identity::IdentityLink;
pub use retention::Retention;
pub use semantic::QueryEmbedding;
pub use triggers::{ReadyReminder, ReminderTrigger, SavedReminder};

uniffi::setup_scaffolding!();

#[derive(Debug, uniffi::Error)]
pub enum MemoryError {
    InvalidInput(String),
    NotFound(String),
    Storage(String),
    AdmissionBlocked,
}

impl fmt::Display for MemoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(message) => write!(formatter, "invalid input: {message}"),
            Self::NotFound(message) => write!(formatter, "not found: {message}"),
            Self::Storage(message) => write!(formatter, "storage error: {message}"),
            Self::AdmissionBlocked => write!(formatter, "automatic memory capture was blocked"),
        }
    }
}

impl std::error::Error for MemoryError {}

#[derive(uniffi::Record)]
pub struct RecallResult {
    pub record_id: String,
    pub record_kind: String,
    pub content: String,
    pub source_id: Option<String>,
    pub related_entities: Vec<String>,
    pub recorded_at_ms: Option<i64>,
    pub occurred_at_ms: Option<i64>,
    pub valid_from_ms: Option<i64>,
    pub valid_until_ms: Option<i64>,
    pub rejected: bool,
    pub superseded_by: Option<String>,
}

#[derive(uniffi::Enum)]
pub enum Correction {
    Mistake,
    WorldChanged { valid_until_ms: i64 },
}

#[derive(uniffi::Record)]
pub struct StatementInput {
    pub subject_id: String,
    pub property: String,
    pub value_text: Option<String>,
    pub value_entity_id: Option<String>,
    pub source_id: String,
    pub confidence: f64,
    pub valid_from_ms: Option<i64>,
}

#[derive(uniffi::Object)]
pub struct MemoryStore {
    connection: Mutex<Connection>,
}

#[uniffi::export]
impl MemoryStore {
    #[uniffi::constructor]
    pub fn open(path: String) -> Result<Arc<Self>, MemoryError> {
        if path.trim().is_empty() {
            return Err(MemoryError::InvalidInput(
                "database path must not be empty".into(),
            ));
        }

        let connection =
            Connection::open(path).map_err(|error| MemoryError::Storage(error.to_string()))?;
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(storage_error)?;
        connection
            .pragma_update(None, "secure_delete", "ON")
            .map_err(storage_error)?;
        initialize(&connection)?;

        Ok(Arc::new(Self {
            connection: Mutex::new(connection),
        }))
    }

    pub fn record_source(
        &self,
        content: String,
        channel: String,
        actor_id: Option<String>,
        occurred_at_ms: Option<i64>,
    ) -> Result<String, MemoryError> {
        validate_text("content", &content, 1_000_000)?;
        validate_text("channel", &channel, 128)?;

        let mut connection = self.lock()?;
        let transaction = connection.transaction().map_err(storage_error)?;
        let id = insert_source(
            &transaction,
            &content,
            &channel,
            actor_id.as_deref(),
            occurred_at_ms,
        )?;
        transaction.commit().map_err(storage_error)?;

        Ok(id)
    }

    pub fn record_summary(
        &self,
        content: String,
        inputs: Vec<String>,
        occurred_at_ms: Option<i64>,
    ) -> Result<String, MemoryError> {
        validate_text("summary", &content, 1_000_000)?;
        if inputs.is_empty() || inputs.len() > 1_000 {
            return Err(MemoryError::InvalidInput(
                "summary requires between 1 and 1000 input sources".into(),
            ));
        }
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let id = insert_source(&transaction, &content, "summary", None, occurred_at_ms)?;
        for input in inputs {
            if input == id {
                return Err(MemoryError::InvalidInput(
                    "summary cannot depend on itself".into(),
                ));
            }
            require_id(&transaction, "sources", &input)?;
            transaction
                .execute(
                    "INSERT INTO source_derivation (output_id, input_id) VALUES (?1, ?2)
                     ON CONFLICT(output_id, input_id) DO NOTHING",
                    params![id, input],
                )
                .map_err(storage_error)?;
        }
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }

    pub fn record_entity(&self, kind: String, name: String) -> Result<String, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection.transaction().map_err(storage_error)?;
        let id = insert_entity(&transaction, &kind, &name)?;
        transaction.commit().map_err(storage_error)?;

        Ok(id)
    }

    pub fn assert_statement(&self, input: StatementInput) -> Result<String, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection.transaction().map_err(storage_error)?;
        let id = insert_statement(&transaction, input)?;
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }

    pub fn add_statement_evidence(
        &self,
        statement_id: String,
        source_id: String,
    ) -> Result<(), MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        claim_slot(&transaction, &statement_id)?;
        require_id(&transaction, "sources", &source_id)?;
        transaction
            .execute(
                "INSERT INTO statement_evidence (statement_id, source_id) VALUES (?1, ?2)
                 ON CONFLICT(statement_id, source_id) DO NOTHING",
                params![statement_id, source_id],
            )
            .map_err(storage_error)?;
        transaction.commit().map_err(storage_error)
    }
}

fn insert_entity(
    transaction: &Transaction<'_>,
    kind: &str,
    name: &str,
) -> Result<String, MemoryError> {
    validate_text("kind", kind, 128)?;
    validate_text("name", name, 512)?;
    let id = uuid_v7(transaction)?;
    transaction
        .execute(
            "INSERT INTO entities (id, kind, name, recorded_at_ms) VALUES (?1, ?2, ?3, ?4)",
            params![id, kind, name, now_ms()?],
        )
        .map_err(storage_error)?;
    transaction
        .execute(
            "INSERT INTO memory_search (record_id, record_kind, content) VALUES (?1, 'entity', ?2)",
            params![id, name],
        )
        .map_err(storage_error)?;
    Ok(id)
}

fn insert_statement(
    transaction: &Transaction<'_>,
    input: StatementInput,
) -> Result<String, MemoryError> {
    validate_text("property", &input.property, 256)?;
    if input.value_text.is_some() == input.value_entity_id.is_some() {
        return Err(MemoryError::InvalidInput(
            "provide exactly one of value_text or value_entity_id".into(),
        ));
    }
    if let Some(value) = &input.value_text {
        validate_text("value_text", value, 1_000_000)?;
    }
    if !input.confidence.is_finite() || !(0.0..=1.0).contains(&input.confidence) {
        return Err(MemoryError::InvalidInput(
            "confidence must be between 0 and 1".into(),
        ));
    }

    require_id(transaction, "entities", &input.subject_id)?;
    require_id(transaction, "sources", &input.source_id)?;
    if let Some(entity_id) = &input.value_entity_id {
        require_id(transaction, "entities", entity_id)?;
    }

    let id = uuid_v7(transaction)?;
    let recorded_at_ms = now_ms()?;
    transaction
        .execute(
            "INSERT INTO statements
                    (id, subject_id, property, value_text, value_entity_id, source_id,
                     confidence, recorded_at_ms, valid_from_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                id,
                input.subject_id,
                input.property,
                input.value_text,
                input.value_entity_id,
                input.source_id,
                input.confidence,
                recorded_at_ms,
                input.valid_from_ms
            ],
        )
        .map_err(storage_error)?;
    transaction
        .execute(
            "INSERT INTO statement_evidence (statement_id, source_id) VALUES (?1, ?2)",
            params![id, input.source_id],
        )
        .map_err(storage_error)?;
    let indexed_content = statement_search_text(
        transaction,
        &input.subject_id,
        &input.property,
        input.value_text.as_deref(),
        input.value_entity_id.as_deref(),
    )?;
    transaction
        .execute(
            "INSERT INTO memory_search (record_id, record_kind, content)
                 VALUES (?1, 'statement', ?2)",
            params![id, indexed_content],
        )
        .map_err(storage_error)?;
    Ok(id)
}

#[uniffi::export]
impl MemoryStore {
    pub fn recall(&self, query: String, limit: u32) -> Result<Vec<RecallResult>, MemoryError> {
        self.search(query, limit, false)
    }

    pub fn search(
        &self,
        query: String,
        limit: u32,
        include_archived: bool,
    ) -> Result<Vec<RecallResult>, MemoryError> {
        self.ranked_search(query, limit, include_archived, None)
    }

    pub fn ranked_search(
        &self,
        query: String,
        limit: u32,
        include_archived: bool,
        embedding: Option<QueryEmbedding>,
    ) -> Result<Vec<RecallResult>, MemoryError> {
        validate_text("query", &query, 1_000)?;
        validate_limit(limit)?;
        let match_query = fts_match_query(&query)?;

        let connection = self.lock()?;
        let candidate_limit = (limit * 2).min(100);
        let mut statement = connection
            .prepare(
                "SELECT search.record_id, search.record_kind
                 FROM memory_search AS search
                 LEFT JOIN statement_corrections AS correction
                   ON search.record_kind = 'statement' AND correction.statement_id = search.record_id
                 LEFT JOIN visible_statements AS claim
                   ON search.record_kind = 'statement' AND claim.id = search.record_id
                 LEFT JOIN extracted_entities AS derived
                   ON search.record_kind = 'entity' AND derived.id = search.record_id
                 LEFT JOIN capture_metadata AS metadata
                   ON metadata.source_id = COALESCE(claim.source_id, derived.source_id, search.record_id)
                 WHERE memory_search MATCH ?1 AND COALESCE(correction.rejected, 0) = 0
                   AND (?3 OR metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?4)
                   AND (
                       (search.record_kind = 'source' AND EXISTS (
                            SELECT 1 FROM visible_sources WHERE id = search.record_id))
                    OR (search.record_kind = 'entity' AND EXISTS (
                            SELECT 1 FROM visible_entities WHERE id = search.record_id))
                    OR (search.record_kind = 'statement' AND claim.id IS NOT NULL)
                   )
                 ORDER BY rank, search.record_id DESC
                 LIMIT ?2",
            )
            .map_err(storage_error)?;
        let matches = statement
            .query_map(
                params![match_query, candidate_limit, include_archived, now_ms()?],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)?;
        let linked = semantic::graph_sources(
            &connection,
            &match_query,
            2,
            candidate_limit,
            1_000_000,
            include_archived,
        )?;
        let similar = if let Some(embedding) = embedding {
            semantic::similar_sources(
                &connection,
                embedding,
                2,
                candidate_limit as usize,
                1_000_000,
                include_archived,
            )?
        } else {
            Vec::new()
        };
        let kinds = matches
            .iter()
            .map(|(id, kind)| (id.as_str(), kind.as_str()))
            .collect::<std::collections::HashMap<_, _>>();
        let ranked = semantic::fuse(
            matches.iter().map(|(id, _)| id.clone()).collect(),
            linked,
            similar,
        );
        let mut results = Vec::new();
        for id in ranked.into_iter().take(limit as usize) {
            let kind = kinds.get(id.as_str()).copied().unwrap_or("source");
            if let Some(item) = load_recall_result(&connection, &id, kind)? {
                results.push(item);
            }
        }
        Ok(results)
    }

    pub fn source(&self, id: String) -> Result<RecallResult, MemoryError> {
        let connection = self.lock()?;
        load_recall_result(&connection, &id, "source")?
            .ok_or_else(|| MemoryError::NotFound(format!("source {id}")))
    }

    pub fn timeline(
        &self,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        limit: u32,
    ) -> Result<Vec<RecallResult>, MemoryError> {
        self.filtered_timeline(start_ms, end_ms, None, limit)
    }

    pub fn filtered_timeline(
        &self,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        entity_id: Option<String>,
        limit: u32,
    ) -> Result<Vec<RecallResult>, MemoryError> {
        self.scoped_timeline(start_ms, end_ms, entity_id, None, limit)
    }

    pub fn scoped_timeline(
        &self,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        entity_id: Option<String>,
        scope: Option<String>,
        limit: u32,
    ) -> Result<Vec<RecallResult>, MemoryError> {
        validate_limit(limit)?;
        if let Some(value) = &scope {
            validate_text("scope", value, 256)?;
        }
        if matches!((start_ms, end_ms), (Some(start), Some(end)) if start > end) {
            return Err(MemoryError::InvalidInput(
                "start_ms must not be later than end_ms".into(),
            ));
        }

        let connection = self.lock()?;
        if let Some(id) = &entity_id {
            require_id(&connection, "entities", id)?;
        }
        let mut statement = connection
            .prepare(
                "SELECT source.id
                 FROM visible_sources AS source LEFT JOIN source_context_details AS details ON details.source_id = source.id
                 WHERE (?1 IS NULL OR CASE
                     WHEN details.end_ms IS NOT NULL THEN details.end_ms > ?1
                     WHEN details.precision = 'range' THEN 1
                     ELSE COALESCE(source.occurred_at_ms, source.recorded_at_ms) >= ?1 END)
                   AND (?2 IS NULL OR CASE WHEN details.precision = 'range' AND source.occurred_at_ms IS NULL THEN 1
                     ELSE COALESCE(source.occurred_at_ms, source.recorded_at_ms) <= ?2 END)
                   AND (?4 IS NULL OR details.place_id = ?4 OR EXISTS (
                       SELECT 1 FROM visible_statements AS claim
                       JOIN statement_evidence AS evidence ON evidence.statement_id = claim.id
                       WHERE evidence.source_id = source.id AND ?4 IN (claim.subject_id, claim.value_entity_id)
                   ))
                   AND (?5 IS NULL OR EXISTS (
                       SELECT 1 FROM source_scopes AS scopes WHERE scopes.source_id = source.id AND scopes.scope = ?5
                   ))
                 ORDER BY CASE WHEN occurred_at_ms IS NULL THEN 1 ELSE 0 END,
                          occurred_at_ms DESC, recorded_at_ms DESC, source.id
                 LIMIT ?3",
            )
            .map_err(storage_error)?;
        let ids = statement
            .query_map(params![start_ms, end_ms, limit, entity_id, scope], |row| {
                row.get::<_, String>(0)
            })
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)?;
        ids.iter()
            .filter_map(|id| match load_recall_result(&connection, id, "source") {
                Ok(Some(item)) => Some(Ok(item)),
                Ok(None) => None,
                Err(error) => Some(Err(error)),
            })
            .collect()
    }

    pub fn entity_profile(
        &self,
        entity_id: String,
        limit: u32,
    ) -> Result<Vec<RecallResult>, MemoryError> {
        validate_limit(limit)?;
        let connection = self.lock()?;
        require_id(&connection, "entities", &entity_id)?;
        let mut statement = connection
            .prepare(&format!(
                "{} SELECT id
                 FROM visible_statements
                 WHERE subject_id IN (SELECT id FROM identities) OR value_entity_id IN (SELECT id FROM identities)
                 ORDER BY recorded_at_ms DESC, id
                 LIMIT ?2",
                 identity::GROUP_CTE,
            ))
            .map_err(storage_error)?;
        let ids = statement
            .query_map(params![entity_id, limit], |row| row.get::<_, String>(0))
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)?;
        ids.iter()
            .filter_map(
                |id| match load_recall_result(&connection, id, "statement") {
                    Ok(Some(item)) => Some(Ok(item)),
                    Ok(None) => None,
                    Err(error) => Some(Err(error)),
                },
            )
            .collect()
    }

    pub fn correct_statement(
        &self,
        statement_id: String,
        replacement_id: String,
        correction: Correction,
    ) -> Result<(), MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        apply_correction(&transaction, &statement_id, &replacement_id, correction)?;
        transaction.commit().map_err(storage_error)
    }

    pub fn replace_statement(
        &self,
        statement_id: String,
        replacement: StatementInput,
        correction: Correction,
    ) -> Result<String, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let id = insert_statement(&transaction, replacement)?;
        apply_correction(&transaction, &statement_id, &id, correction)?;
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }

    pub fn replace_text_statement(
        &self,
        statement_id: String,
        value: String,
        source_id: String,
        correction: Correction,
    ) -> Result<String, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let (subject_id, property, previous_start, plain_text) = transaction
            .query_row(
                "SELECT subject_id, property, valid_from_ms, value_text IS NOT NULL
                   AND NOT EXISTS (SELECT 1 FROM typed_claims WHERE statement_id = claim.id)
                 FROM visible_statements AS claim WHERE id = ?1",
                [&statement_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get::<_, bool>(3)?,
                    ))
                },
            )
            .optional()
            .map_err(storage_error)?
            .ok_or_else(|| MemoryError::NotFound("statement is unavailable".into()))?;
        if !plain_text {
            return Err(MemoryError::InvalidInput(
                "only an untyped text statement can be corrected this way".into(),
            ));
        }
        let valid_from_ms = match correction {
            Correction::Mistake => previous_start,
            Correction::WorldChanged { valid_until_ms } => Some(valid_until_ms),
        };
        let id = insert_statement(
            &transaction,
            StatementInput {
                subject_id,
                property,
                value_text: Some(value),
                value_entity_id: None,
                source_id,
                confidence: 1.0,
                valid_from_ms,
            },
        )?;
        apply_correction(&transaction, &statement_id, &id, correction)?;
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }
}

fn apply_correction(
    transaction: &Transaction<'_>,
    statement_id: &str,
    replacement_id: &str,
    correction: Correction,
) -> Result<(), MemoryError> {
    if statement_id == replacement_id {
        return Err(MemoryError::InvalidInput(
            "a claim cannot replace itself".into(),
        ));
    }
    let old = claim_slot(transaction, statement_id)?;
    let replacement = claim_slot(transaction, replacement_id)?;
    if (old.0, old.1) != (replacement.0, replacement.1) {
        return Err(MemoryError::InvalidInput(
            "replacement must concern the same subject and property".into(),
        ));
    }
    let (rejected, valid_until_ms) = match correction {
        Correction::Mistake => (true, None),
        Correction::WorldChanged { valid_until_ms }
            if old.2.is_none_or(|start| start < valid_until_ms)
                && replacement.2 == Some(valid_until_ms) =>
        {
            (false, Some(valid_until_ms))
        }
        Correction::WorldChanged { .. } => {
            return Err(MemoryError::InvalidInput(
                "the change must follow the old start and equal the replacement start".into(),
            ));
        }
    };
    let existing: bool = transaction
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM statement_corrections
                               WHERE statement_id IN (?1, ?2))",
            params![statement_id, replacement_id],
            |row| row.get(0),
        )
        .map_err(storage_error)?;
    if existing {
        return Err(MemoryError::InvalidInput(
            "both claims must be uncorrected; correct the latest replacement instead".into(),
        ));
    }
    transaction
        .execute(
            "INSERT INTO statement_corrections
                    (statement_id, replacement_id, rejected, valid_until_ms)
                 VALUES (?1, ?2, ?3, ?4)",
            params![statement_id, replacement_id, rejected, valid_until_ms],
        )
        .map_err(storage_error)?;
    Ok(())
}

#[uniffi::export]
impl MemoryStore {
    pub fn belief_at(
        &self,
        entity_id: String,
        at_ms: i64,
        limit: u32,
    ) -> Result<Vec<RecallResult>, MemoryError> {
        validate_limit(limit)?;
        let connection = self.lock()?;
        require_id(&connection, "entities", &entity_id)?;
        let mut statement = connection
            .prepare(&format!(
                "{} SELECT claim.id
                 FROM visible_statements AS claim
                 LEFT JOIN statement_corrections AS correction ON correction.statement_id = claim.id
                 LEFT JOIN extraction_provenance AS extracted ON extracted.statement_id = claim.id
                 LEFT JOIN typed_claims AS typed ON typed.statement_id = claim.id
                 WHERE claim.subject_id IN (SELECT id FROM identities)
                   AND (claim.valid_from_ms IS NULL OR claim.valid_from_ms <= ?2)
                   AND COALESCE(correction.rejected, 0) = 0
                   AND (correction.valid_until_ms IS NULL OR ?2 < correction.valid_until_ms)
                   AND (typed.valid_end_ms IS NULL OR ?2 < typed.valid_end_ms)
                 ORDER BY extracted.statement_id IS NULL DESC, claim.confidence DESC, claim.recorded_at_ms DESC, claim.id
                 LIMIT ?3",
                 identity::GROUP_CTE,
            ))
            .map_err(storage_error)?;
        let rows = statement
            .query_map(params![entity_id, at_ms, limit], |row| {
                row.get::<_, String>(0)
            })
            .map_err(storage_error)?;
        rows.map(|row| {
            let id = row.map_err(storage_error)?;
            load_recall_result(&connection, &id, "statement")?
                .ok_or_else(|| MemoryError::Storage(format!("missing indexed claim {id}")))
        })
        .collect()
    }
}

impl MemoryStore {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>, MemoryError> {
        self.connection
            .lock()
            .map_err(|_| MemoryError::Storage("database lock was poisoned".into()))
    }
}

fn initialize(connection: &Connection) -> Result<(), MemoryError> {
    let transaction = connection.unchecked_transaction().map_err(storage_error)?;
    let version = transaction
        .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
        .map_err(storage_error)?;
    if version > 1 {
        return Err(MemoryError::Storage(
            "this memory store needs a newer Lorespan version".into(),
        ));
    }
    transaction
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS sources (
                 id TEXT PRIMARY KEY,
                 recorded_at_ms INTEGER NOT NULL,
                 occurred_at_ms INTEGER,
                 actor_id TEXT,
                 channel TEXT NOT NULL,
                 content TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS entities (
                 id TEXT PRIMARY KEY,
                 kind TEXT NOT NULL,
                 name TEXT NOT NULL,
                 recorded_at_ms INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS statements (
                 id TEXT PRIMARY KEY,
                 subject_id TEXT NOT NULL REFERENCES entities(id),
                 property TEXT NOT NULL,
                 value_text TEXT,
                 value_entity_id TEXT REFERENCES entities(id),
                 source_id TEXT NOT NULL REFERENCES sources(id),
                 confidence REAL NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
                 recorded_at_ms INTEGER NOT NULL,
                 valid_from_ms INTEGER,
                 CHECK ((value_text IS NULL) != (value_entity_id IS NULL))
             );
             CREATE INDEX IF NOT EXISTS statements_subject_idx
                 ON statements(subject_id);
             CREATE INDEX IF NOT EXISTS statements_value_entity_idx
                 ON statements(value_entity_id);
             CREATE INDEX IF NOT EXISTS statements_source_idx
                 ON statements(source_id);
             CREATE TABLE IF NOT EXISTS statement_corrections (
                 statement_id TEXT PRIMARY KEY NOT NULL REFERENCES statements(id),
                 replacement_id TEXT REFERENCES statements(id) ON DELETE SET NULL,
                 rejected INTEGER NOT NULL,
                 valid_until_ms INTEGER,
                 CHECK ((rejected = 1 AND valid_until_ms IS NULL) OR
                        (rejected = 0 AND valid_until_ms IS NOT NULL))
             );
             CREATE TABLE IF NOT EXISTS statement_evidence (
                 statement_id TEXT NOT NULL REFERENCES statements(id) ON DELETE CASCADE,
                 source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
                 PRIMARY KEY (statement_id, source_id)
             );
             CREATE INDEX IF NOT EXISTS statement_evidence_by_source ON statement_evidence(source_id);
             INSERT OR IGNORE INTO statement_evidence SELECT id, source_id FROM statements;
             CREATE VIRTUAL TABLE IF NOT EXISTS memory_search
                 USING fts5(record_id UNINDEXED, record_kind UNINDEXED, content);
             INSERT INTO memory_search(memory_search, rank) VALUES ('secure-delete', 1);",
        )
        .map_err(storage_error)?;
    transaction
        .execute_batch(triggers::SCHEMA)
        .map_err(storage_error)?;
    transaction
        .execute_batch(capture::SCHEMA)
        .map_err(storage_error)?;
    if version == 0 {
        transaction
            .execute_batch("DROP VIEW IF EXISTS hidden_records;")
            .map_err(storage_error)?;
    }
    transaction
        .execute_batch(forgetting::SCHEMA)
        .map_err(storage_error)?;
    transaction
        .execute_batch(briefing::SCHEMA)
        .map_err(storage_error)?;
    transaction
        .execute_batch(semantic::SCHEMA)
        .map_err(storage_error)?;
    transaction
        .execute_batch(identity::SCHEMA)
        .map_err(storage_error)?;
    transaction
        .execute_batch(retention::SCHEMA)
        .map_err(storage_error)?;
    transaction
        .execute_batch(envelope::SCHEMA)
        .map_err(storage_error)?;
    transaction
        .execute_batch(claims::SCHEMA)
        .map_err(storage_error)?;
    let legacy_correction_fk: bool = transaction
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_list('statement_corrections')
                           WHERE \"from\" = 'replacement_id' AND on_delete != 'SET NULL')",
            [],
            |row| row.get(0),
        )
        .map_err(storage_error)?;
    if legacy_correction_fk {
        transaction
            .execute_batch(
                "ALTER TABLE statement_corrections RENAME TO old_statement_corrections;
                 CREATE TABLE statement_corrections (
                     statement_id TEXT PRIMARY KEY NOT NULL REFERENCES statements(id),
                     replacement_id TEXT REFERENCES statements(id) ON DELETE SET NULL,
                     rejected INTEGER NOT NULL,
                     valid_until_ms INTEGER,
                     CHECK ((rejected = 1 AND valid_until_ms IS NULL) OR
                            (rejected = 0 AND valid_until_ms IS NOT NULL))
                 );
                 INSERT INTO statement_corrections SELECT * FROM old_statement_corrections;
                 DROP TABLE old_statement_corrections;",
            )
            .map_err(storage_error)?;
    }
    if version == 0 {
        transaction
            .pragma_update(None, "user_version", 1)
            .map_err(storage_error)?;
    }
    transaction.commit().map_err(storage_error)
}

fn load_recall_result(
    connection: &Connection,
    id: &str,
    kind: &str,
) -> Result<Option<RecallResult>, MemoryError> {
    match kind {
        "source" => {
            let source = connection
                .query_row(
                    "SELECT content, recorded_at_ms, occurred_at_ms
                     FROM visible_sources
                     WHERE id = ?1",
                    [id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, Option<i64>>(2)?,
                        ))
                    },
                )
                .optional()
                .map_err(storage_error)?;
            let Some((content, recorded_at_ms, occurred_at_ms)) = source else {
                return Ok(None);
            };
            let related_entities = connection
                .prepare(
                    "SELECT DISTINCT entities.name
                     FROM visible_statements AS statements
                     JOIN entities ON entities.id = statements.subject_id
                     JOIN statement_evidence AS evidence ON evidence.statement_id = statements.id
                     WHERE evidence.source_id = ?1
                     UNION
                     SELECT DISTINCT entities.name
                     FROM visible_statements AS statements
                     JOIN entities ON entities.id = statements.value_entity_id
                     JOIN statement_evidence AS evidence ON evidence.statement_id = statements.id
                     WHERE evidence.source_id = ?1
                     ORDER BY 1",
                )
                .map_err(storage_error)?
                .query_map([id], |row| row.get::<_, String>(0))
                .map_err(storage_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(storage_error)?;
            Ok(Some(RecallResult {
                record_id: id.into(),
                record_kind: kind.into(),
                content,
                source_id: Some(id.into()),
                related_entities,
                recorded_at_ms: Some(recorded_at_ms),
                occurred_at_ms,
                valid_from_ms: None,
                valid_until_ms: None,
                rejected: false,
                superseded_by: None,
            }))
        }
        "entity" => {
            let entity = connection
                .query_row(
                    "SELECT name, recorded_at_ms FROM visible_entities WHERE id = ?1",
                    [id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()
                .map_err(storage_error)?;
            Ok(entity.map(|(content, recorded_at_ms)| RecallResult {
                record_id: id.into(),
                record_kind: kind.into(),
                content,
                source_id: None,
                related_entities: Vec::new(),
                recorded_at_ms: Some(recorded_at_ms),
                occurred_at_ms: None,
                valid_from_ms: None,
                valid_until_ms: None,
                rejected: false,
                superseded_by: None,
            }))
        }
        "statement" => {
            let statement = connection
                .query_row(
                    "SELECT subject.name, statements.property, statements.value_text,
                            value_entity.name, value_entity.id, statements.source_id,
                            statements.recorded_at_ms, statements.valid_from_ms,
                            sources.occurred_at_ms, correction.valid_until_ms,
                            COALESCE(correction.rejected, 0), replacement.id
                     FROM visible_statements AS statements
                     JOIN entities AS subject ON subject.id = statements.subject_id
                     LEFT JOIN entities AS value_entity
                         ON value_entity.id = statements.value_entity_id
                     JOIN sources ON sources.id = statements.source_id
                     LEFT JOIN statement_corrections AS correction
                         ON correction.statement_id = statements.id
                     LEFT JOIN visible_statements AS replacement ON replacement.id = correction.replacement_id
                     WHERE statements.id = ?1",
                    [id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<String>>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, String>(5)?,
                            row.get::<_, i64>(6)?,
                            row.get::<_, Option<i64>>(7)?,
                            row.get::<_, Option<i64>>(8)?,
                            row.get::<_, Option<i64>>(9)?,
                            row.get::<_, bool>(10)?,
                            row.get::<_, Option<String>>(11)?,
                        ))
                    },
                )
                .optional()
                .map_err(storage_error)?;
            let Some((
                subject,
                property,
                value_text,
                value_entity,
                value_entity_id,
                source_id,
                recorded_at_ms,
                valid_from_ms,
                occurred_at_ms,
                valid_until_ms,
                rejected,
                superseded_by,
            )) = statement
            else {
                return Ok(None);
            };
            let value = value_entity
                .or(value_text)
                .unwrap_or_else(|| "unknown".into());
            let content = format!("{subject} {property} {value}");
            let related_entities = match value_entity_id {
                Some(_) => vec![subject, value],
                _ => vec![subject],
            };
            Ok(Some(RecallResult {
                record_id: id.into(),
                record_kind: kind.into(),
                content,
                source_id: Some(source_id),
                related_entities,
                recorded_at_ms: Some(recorded_at_ms),
                occurred_at_ms,
                valid_from_ms,
                valid_until_ms,
                rejected,
                superseded_by,
            }))
        }
        _ => Ok(None),
    }
}

fn insert_source(
    transaction: &Transaction<'_>,
    content: &str,
    channel: &str,
    actor_id: Option<&str>,
    occurred_at_ms: Option<i64>,
) -> Result<String, MemoryError> {
    let id = uuid_v7(transaction)?;
    transaction
        .execute(
            "INSERT INTO sources (id, recorded_at_ms, occurred_at_ms, actor_id, channel, content)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![id, now_ms()?, occurred_at_ms, actor_id, channel, content],
        )
        .map_err(storage_error)?;
    transaction
        .execute(
            "INSERT INTO memory_search (record_id, record_kind, content) VALUES (?1, 'source', ?2)",
            params![id, content],
        )
        .map_err(storage_error)?;
    Ok(id)
}

fn claim_slot(
    connection: &Connection,
    id: &str,
) -> Result<(String, String, Option<i64>), MemoryError> {
    connection
        .query_row(
            "SELECT subject_id, property, valid_from_ms FROM visible_statements WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(storage_error)?
        .ok_or_else(|| MemoryError::NotFound(format!("statement {id}")))
}

fn statement_search_text(
    transaction: &Transaction<'_>,
    subject_id: &str,
    property: &str,
    value_text: Option<&str>,
    value_entity_id: Option<&str>,
) -> Result<String, MemoryError> {
    let subject_name = entity_name(transaction, subject_id)?;
    let value = match value_entity_id {
        Some(id) => entity_name(transaction, id)?,
        None => value_text.unwrap_or_default().into(),
    };
    Ok(format!("{subject_name} {property} {value}"))
}

fn entity_name(connection: &Connection, id: &str) -> Result<String, MemoryError> {
    connection
        .query_row("SELECT name FROM entities WHERE id = ?1", [id], |row| {
            row.get(0)
        })
        .map_err(storage_error)
}

fn require_id(connection: &Connection, table: &str, id: &str) -> Result<(), MemoryError> {
    let query = match table {
        "entities" => "SELECT 1 FROM visible_entities WHERE id = ?1",
        "sources" => "SELECT 1 FROM visible_sources WHERE id = ?1",
        _ => {
            return Err(MemoryError::Storage(
                "internal error: unsupported record table".into(),
            ));
        }
    };
    let found = connection
        .query_row(query, [id], |_| Ok(()))
        .optional()
        .map_err(storage_error)?;
    if found.is_none() {
        return Err(MemoryError::NotFound(format!("record {id}")));
    }
    Ok(())
}

fn uuid_v7(connection: &Connection) -> Result<String, MemoryError> {
    let timestamp = now_ms()? as u64;
    if timestamp > 0x0000_FFFF_FFFF_FFFF {
        return Err(MemoryError::Storage(
            "system time exceeds the UUIDv7 timestamp range".into(),
        ));
    }
    let random: Vec<u8> = connection
        .query_row("SELECT randomblob(10)", [], |row| row.get(0))
        .map_err(storage_error)?;
    let mut bytes = [0_u8; 16];
    for (index, byte) in bytes[..6].iter_mut().enumerate() {
        *byte = ((timestamp >> (40 - index * 8)) & 0xff) as u8;
    }
    bytes[6] = 0x70 | (random[0] & 0x0f);
    bytes[7] = random[1];
    bytes[8] = 0x80 | (random[2] & 0x3f);
    bytes[9..].copy_from_slice(&random[3..10]);
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    ))
}

fn now_ms() -> Result<i64, MemoryError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| MemoryError::Storage("system clock is before Unix epoch".into()))?;
    i64::try_from(duration.as_millis())
        .map_err(|_| MemoryError::Storage("system time is out of range".into()))
}

fn validate_limit(limit: u32) -> Result<(), MemoryError> {
    if limit == 0 || limit > 100 {
        return Err(MemoryError::InvalidInput(
            "limit must be between 1 and 100".into(),
        ));
    }
    Ok(())
}

fn validate_text(field: &str, value: &str, max_bytes: usize) -> Result<(), MemoryError> {
    if value.trim().is_empty() {
        return Err(MemoryError::InvalidInput(format!(
            "{field} must not be empty"
        )));
    }
    if value.len() > max_bytes {
        return Err(MemoryError::InvalidInput(format!(
            "{field} exceeds {max_bytes} bytes"
        )));
    }
    Ok(())
}

fn fts_match_query(query: &str) -> Result<String, MemoryError> {
    let terms = query
        .split_whitespace()
        .map(|term| term.trim_matches(|character: char| !character.is_alphanumeric()))
        .filter(|term| !term.is_empty())
        .map(|term| format!("\"{}\"", term.replace('"', "\"\"")))
        .collect::<Vec<_>>();
    if terms.is_empty() {
        return Err(MemoryError::InvalidInput(
            "query must contain at least one searchable word".into(),
        ));
    }
    Ok(terms.join(" OR "))
}

fn storage_error(error: rusqlite::Error) -> MemoryError {
    MemoryError::Storage(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn test_path() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after Unix epoch")
            .as_nanos();
        std::env::temp_dir()
            .join(format!(
                "lorespan-{}-{nanos}-{}.sqlite",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed),
            ))
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn records_and_recalls_source_entity_and_statement_after_reopen() {
        let path = test_path();
        let source_id;
        {
            let store = MemoryStore::open(path.clone()).expect("open store");
            source_id = store
                .record_source(
                    "I met Sam at a robotics conference last week.".into(),
                    "chat".into(),
                    None,
                    None,
                )
                .expect("record source");
            let sam_id = store
                .record_entity("person".into(), "Sam".into())
                .expect("record person");
            let meeting_id = store
                .record_entity("event".into(), "Robotics conference".into())
                .expect("record event");
            store
                .assert_statement(StatementInput {
                    subject_id: meeting_id,
                    property: "participant".into(),
                    value_text: None,
                    value_entity_id: Some(sam_id),
                    source_id: source_id.clone(),
                    confidence: 1.0,
                    valid_from_ms: None,
                })
                .expect("record claim");
        }

        let reopened = MemoryStore::open(path.clone()).expect("reopen store");
        let results = reopened
            .recall("conference".into(), 10)
            .expect("recall after reopen");
        assert!(results.iter().any(|result| {
            result.source_id.as_deref() == Some(&source_id)
                && result.related_entities.iter().any(|name| name == "Sam")
        }));

        let uuid = reopened
            .record_entity("topic".into(), "Memory".into())
            .expect("generate UUIDv7");
        assert_eq!(uuid.as_bytes()[14], b'7');
        assert!(matches!(uuid.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));

        drop(reopened);
        std::fs::remove_file(&path).expect("remove test database");
    }

    #[test]
    fn rejects_invalid_statement_values_and_confidence() {
        let path = test_path();
        let store = MemoryStore::open(path.clone()).expect("open store");
        let source_id = store
            .record_source("A source.".into(), "chat".into(), None, None)
            .expect("record source");
        let subject_id = store
            .record_entity("person".into(), "Sam".into())
            .expect("record entity");

        let result = store.assert_statement(StatementInput {
            subject_id: subject_id.clone(),
            property: "works on".into(),
            value_text: Some("robotics".into()),
            value_entity_id: Some(subject_id.clone()),
            source_id: source_id.clone(),
            confidence: 1.0,
            valid_from_ms: None,
        });
        assert!(matches!(result, Err(MemoryError::InvalidInput(_))));

        let result = store.assert_statement(StatementInput {
            subject_id,
            property: "works on".into(),
            value_text: Some("robotics".into()),
            value_entity_id: None,
            source_id,
            confidence: 1.5,
            valid_from_ms: None,
        });
        assert!(matches!(result, Err(MemoryError::InvalidInput(_))));

        drop(store);
        std::fs::remove_file(&path).expect("remove test database");
    }

    #[test]
    fn recall_treats_query_as_plain_text_and_rejects_empty_terms() {
        let path = test_path();
        let store = MemoryStore::open(path.clone()).expect("open store");
        store
            .record_source(
                "I met Sam at a robotics conference.".into(),
                "chat".into(),
                None,
                None,
            )
            .expect("record source");

        assert!(
            !store
                .recall("conference OR".into(), 10)
                .expect("search punctuation safely")
                .is_empty()
        );
        assert!(matches!(
            store.recall(" ... !!! ".into(), 10),
            Err(MemoryError::InvalidInput(_))
        ));

        drop(store);
        std::fs::remove_file(&path).expect("remove test database");
    }

    #[test]
    fn timeline_filters_sources_and_entity_profile_returns_evidence() {
        let path = test_path();
        let store = MemoryStore::open(path.clone()).expect("open store");
        let source_id = store
            .record_source(
                "Sam attended the robotics conference.".into(),
                "chat".into(),
                None,
                Some(1_000),
            )
            .expect("record dated source");
        store
            .record_source(
                "A later unrelated event.".into(),
                "chat".into(),
                None,
                Some(2_000),
            )
            .expect("record later source");
        let sam_id = store
            .record_entity("person".into(), "Sam".into())
            .expect("record person");
        let conference_id = store
            .record_entity("event".into(), "Robotics conference".into())
            .expect("record event");
        let statement_id = store
            .assert_statement(StatementInput {
                subject_id: conference_id,
                property: "participant".into(),
                value_text: None,
                value_entity_id: Some(sam_id.clone()),
                source_id: source_id.clone(),
                confidence: 1.0,
                valid_from_ms: Some(1_000),
            })
            .expect("record statement");

        let timeline = store
            .timeline(Some(1_000), Some(1_000), 10)
            .expect("query timeline");
        assert_eq!(timeline.len(), 1);
        assert_eq!(timeline[0].record_id, source_id);
        assert_eq!(timeline[0].occurred_at_ms, Some(1_000));

        let profile = store
            .entity_profile(sam_id, 10)
            .expect("query entity profile");
        assert_eq!(profile.len(), 1);
        assert_eq!(profile[0].record_id, statement_id);
        assert_eq!(profile[0].source_id.as_deref(), Some(source_id.as_str()));
        assert_eq!(profile[0].occurred_at_ms, Some(1_000));
        assert_eq!(profile[0].valid_from_ms, Some(1_000));
        assert!(profile[0].related_entities.iter().any(|name| name == "Sam"));
        assert!(matches!(
            store.timeline(Some(2_000), Some(1_000), 10),
            Err(MemoryError::InvalidInput(_))
        ));

        drop(store);
        std::fs::remove_file(&path).expect("remove test database");
    }

    #[test]
    fn corrections_preserve_history_and_distinguish_mistakes_from_changes() {
        let store = MemoryStore::open(":memory:".into()).expect("open store");
        let sam = store.record_entity("person".into(), "Sam".into()).unwrap();
        let claim = |value: &str, from| {
            let source = store
                .record_source("User report".into(), "chat".into(), None, from)
                .unwrap();
            store
                .assert_statement(StatementInput {
                    subject_id: sam.clone(),
                    property: "lives in".into(),
                    value_text: Some(value.into()),
                    value_entity_id: None,
                    source_id: source,
                    confidence: 1.0,
                    valid_from_ms: from,
                })
                .unwrap()
        };
        let old = claim("Paris", Some(100));
        let mistake = claim("Lyon", Some(200));
        let new = claim("Nice", Some(200));
        assert!(matches!(
            store.correct_statement(
                old.clone(),
                new.clone(),
                Correction::WorldChanged {
                    valid_until_ms: 199
                },
            ),
            Err(MemoryError::InvalidInput(_))
        ));
        store
            .correct_statement(
                old.clone(),
                new.clone(),
                Correction::WorldChanged {
                    valid_until_ms: 200,
                },
            )
            .unwrap();
        store
            .correct_statement(mistake.clone(), new.clone(), Correction::Mistake)
            .unwrap();

        assert_eq!(
            store.belief_at(sam.clone(), 199, 10).unwrap()[0].record_id,
            old
        );
        let current = store.belief_at(sam.clone(), 200, 10).unwrap();
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].record_id, new);
        assert!(store.recall("Lyon".into(), 10).unwrap().is_empty());
        let history = store.entity_profile(sam, 10).unwrap();
        assert!(history.iter().any(|entry| {
            entry.record_id == old
                && entry.valid_until_ms == Some(200)
                && entry.superseded_by.as_ref() == Some(&new)
        }));
        assert!(
            history
                .iter()
                .any(|entry| entry.record_id == mistake && entry.rejected)
        );
    }
}
