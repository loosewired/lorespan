use std::collections::HashMap;

use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use crate::{
    MemoryError, MemoryStore, Sensitivity, SourceDetails, StatementInput, envelope, insert_entity,
    insert_source, insert_statement, now_ms, require_id, storage_error, validate_limit,
    validate_text,
};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS capture_events (
    event_id TEXT PRIMARY KEY NOT NULL,
    source_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS source_fingerprints (
    source_id TEXT PRIMARY KEY NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    fingerprint TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS source_fingerprint_value ON source_fingerprints(fingerprint);
CREATE TABLE IF NOT EXISTS forgotten_fingerprints (
    fingerprint TEXT PRIMARY KEY NOT NULL
);
CREATE TABLE IF NOT EXISTS capture_metadata (
    source_id TEXT PRIMARY KEY NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    thread_id TEXT,
    device_id TEXT,
    archive_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS extraction_queue (
    source_id TEXT PRIMARY KEY NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    retry_at_ms INTEGER NOT NULL,
    completed_at_ms INTEGER
);
CREATE TABLE IF NOT EXISTS extraction_provenance (
    statement_id TEXT PRIMARY KEY NOT NULL REFERENCES statements(id) ON DELETE CASCADE,
    producer TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS extracted_entities (
    id TEXT PRIMARY KEY NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS daily_summary_inputs (
    source_id TEXT PRIMARY KEY NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    summary_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE
);";

#[derive(uniffi::Enum)]
pub enum SourceKind {
    Message,
    Action,
    Document,
    Inference,
}

#[derive(uniffi::Record)]
pub struct CaptureInput {
    pub event_id: String,
    pub content: String,
    pub kind: SourceKind,
    pub channel: String,
    pub actor_id: Option<String>,
    pub thread_id: Option<String>,
    pub device_id: Option<String>,
    pub sensitivity: Sensitivity,
    pub occurred_at_ms: Option<i64>,
    pub archive_at_ms: Option<i64>,
    pub extract: bool,
}

#[derive(uniffi::Record)]
pub struct CaptureAdmission {
    pub fingerprint: String,
    pub voluntary: bool,
}

#[derive(uniffi::Record)]
pub struct CapturedSource {
    pub id: String,
    pub content: String,
    pub occurred_at_ms: i64,
}

#[derive(uniffi::Record)]
pub struct ThreadMessage {
    pub id: String,
    pub actor: String,
    pub content: String,
}

#[derive(uniffi::Record)]
pub struct SourceContext {
    pub actor_id: Option<String>,
    pub channel: String,
    pub kind: Option<String>,
    pub thread_id: Option<String>,
    pub device_id: Option<String>,
    pub archive_at_ms: Option<i64>,
    pub sensitivity: Sensitivity,
    pub derived_from: Vec<String>,
    pub details: Option<SourceDetails>,
}

#[derive(uniffi::Record)]
pub struct ActiveThread {
    pub id: String,
    pub last_activity_ms: i64,
}

#[derive(uniffi::Record)]
pub struct EntityCandidate {
    pub kind: String,
    pub name: String,
}

#[derive(uniffi::Enum)]
pub enum ExtractedValue {
    Entity { entity: EntityCandidate },
    Text { content: String },
}

#[derive(uniffi::Record)]
pub struct ExtractedClaim {
    pub subject: EntityCandidate,
    pub property: String,
    pub value: ExtractedValue,
    pub confidence: f64,
    pub valid_from_ms: Option<i64>,
}

const DAY_MS: i64 = 86_400_000;

#[uniffi::export]
impl MemoryStore {
    pub fn source_context(&self, id: String) -> Result<SourceContext, MemoryError> {
        let connection = self.lock()?;
        let (actor_id, channel, kind, thread_id, device_id, archive_at_ms, level) = connection
            .query_row(
                "SELECT source.actor_id, source.channel, metadata.kind, metadata.thread_id,
                        metadata.device_id, metadata.archive_at_ms, COALESCE(sensitivity.level, 0)
                 FROM visible_sources AS source
                 LEFT JOIN capture_metadata AS metadata ON metadata.source_id = source.id
                 LEFT JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
                 WHERE source.id = ?1",
                [&id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .optional()
            .map_err(storage_error)?
            .ok_or_else(|| MemoryError::NotFound(format!("source {id}")))?;
        let derived_from = connection
            .prepare(
                "SELECT input_id FROM source_derivation WHERE output_id = ?1 ORDER BY input_id",
            )
            .map_err(storage_error)?
            .query_map([&id], |row| row.get(0))
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)?;
        let sensitivity = match level {
            0 => Sensitivity::Normal,
            1 => Sensitivity::Personal,
            2 => Sensitivity::Secret,
            _ => {
                return Err(MemoryError::Storage(
                    "source has invalid sensitivity".into(),
                ));
            }
        };
        Ok(SourceContext {
            actor_id,
            channel,
            kind,
            thread_id,
            device_id,
            archive_at_ms,
            sensitivity,
            derived_from,
            details: envelope::details(&connection, &id)?,
        })
    }

    pub fn active_threads(
        &self,
        since_ms: i64,
        limit: u32,
    ) -> Result<Vec<ActiveThread>, MemoryError> {
        validate_limit(limit)?;
        let connection = self.lock()?;
        let mut query = connection.prepare(
            "SELECT metadata.thread_id, MAX(source.recorded_at_ms) AS activity
             FROM visible_sources AS source JOIN capture_metadata AS metadata ON metadata.source_id = source.id
             WHERE metadata.thread_id IS NOT NULL AND source.recorded_at_ms >= ?1
               AND (metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?2)
             GROUP BY metadata.thread_id ORDER BY activity DESC, metadata.thread_id LIMIT ?3",
        ).map_err(storage_error)?;
        query
            .query_map(params![since_ms, now_ms()?, limit], |row| {
                Ok(ActiveThread {
                    id: row.get(0)?,
                    last_activity_ms: row.get(1)?,
                })
            })
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)
    }

    pub fn recent_thread(
        &self,
        thread_id: String,
        limit: u32,
    ) -> Result<Vec<ThreadMessage>, MemoryError> {
        validate_limit(limit)?;
        validate_text("thread id", &thread_id, 512)?;
        let connection = self.lock()?;
        let mut query = connection.prepare(
            "SELECT source.id, source.actor_id, source.content
             FROM visible_sources AS source JOIN capture_metadata AS metadata ON metadata.source_id = source.id
             JOIN sources AS stored ON stored.id = source.id
             JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
             WHERE metadata.thread_id = ?1 AND metadata.kind = 'message'
               AND source.actor_id IN ('user', 'roscoe') AND sensitivity.level < 2
               AND (metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?2)
             ORDER BY source.recorded_at_ms DESC, stored.rowid DESC LIMIT ?3",
        ).map_err(storage_error)?;
        let mut messages = query
            .query_map(params![thread_id, now_ms()?, limit], |row| {
                Ok(ThreadMessage {
                    id: row.get(0)?,
                    actor: row.get(1)?,
                    content: row.get(2)?,
                })
            })
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)?;
        messages.reverse();
        Ok(messages)
    }

    pub fn capture(&self, input: CaptureInput) -> Result<String, MemoryError> {
        self.capture_with_evidence(input, Vec::new())
    }

    pub fn capture_with_evidence(
        &self,
        input: CaptureInput,
        evidence: Vec<String>,
    ) -> Result<String, MemoryError> {
        self.capture_with_details(input, evidence, None)
    }

    pub fn capture_with_details(
        &self,
        input: CaptureInput,
        evidence: Vec<String>,
        details: Option<SourceDetails>,
    ) -> Result<String, MemoryError> {
        self.capture_admitted(input, evidence, details, None)
    }

    pub fn capture_admitted(
        &self,
        input: CaptureInput,
        evidence: Vec<String>,
        details: Option<SourceDetails>,
        admission: Option<CaptureAdmission>,
    ) -> Result<String, MemoryError> {
        validate_text("event id", &input.event_id, 256)?;
        if evidence.len() > 100 {
            return Err(MemoryError::InvalidInput(
                "a source may depend on at most 100 records".into(),
            ));
        }
        validate_text("content", &input.content, 1_000_000)?;
        validate_text("channel", &input.channel, 128)?;
        for (field, value) in [
            ("actor id", &input.actor_id),
            ("thread id", &input.thread_id),
            ("device id", &input.device_id),
        ] {
            if let Some(value) = value {
                validate_text(field, value, if field == "thread id" { 512 } else { 256 })?;
            }
        }
        let level = match input.sensitivity {
            Sensitivity::Normal => 0,
            Sensitivity::Personal => 1,
            Sensitivity::Secret => 2,
        };
        let kind = match input.kind {
            SourceKind::Message => "message",
            SourceKind::Action => "action",
            SourceKind::Document => "document",
            SourceKind::Inference => "inference",
        };
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        if let Some((source_id, previous)) = transaction
            .query_row(
                "SELECT event.source_id, source.content
                 FROM capture_events AS event LEFT JOIN sources AS source ON source.id = event.source_id
                 WHERE event_id = ?1",
                [&input.event_id],
                |row| Ok((row.get(0)?, row.get::<_, Option<String>>(1)?)),
            )
            .optional()
            .map_err(storage_error)?
        {
            if previous.is_some_and(|content| content != input.content) {
                return Err(MemoryError::InvalidInput(
                    "this capture event already refers to different content".into(),
                ));
            }
            return Ok(source_id);
        }
        for source in &evidence {
            require_id(&transaction, "sources", source)?;
        }
        if let Some(admission) = &admission {
            if admission.fingerprint.len() != 64
                || !admission
                    .fingerprint
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
            {
                return Err(MemoryError::InvalidInput(
                    "expected a 32-byte keyed fingerprint in hex".into(),
                ));
            }
            if !admission.voluntary {
                let blocked: bool = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM forgotten_fingerprints WHERE fingerprint = ?1)
                         OR EXISTS(
                             SELECT 1 FROM source_fingerprints JOIN hidden_records ON record_id = source_id
                             WHERE fingerprint = ?1
                         )",
                    [admission.fingerprint.to_ascii_lowercase()],
                    |row| row.get(0),
                ).map_err(storage_error)?;
                if blocked {
                    return Err(MemoryError::AdmissionBlocked);
                }
            }
        }
        let occurred_at_ms = if let Some(at) = details
            .as_ref()
            .and_then(|details| details.occurred.as_ref())
        {
            envelope::validate_time(at)?;
            at.start_ms
        } else {
            input.occurred_at_ms
        };
        let id = insert_source(
            &transaction,
            &input.content,
            &input.channel,
            input.actor_id.as_deref(),
            occurred_at_ms,
        )?;
        transaction
            .execute(
                "INSERT INTO capture_events VALUES (?1, ?2)",
                params![input.event_id, id],
            )
            .map_err(storage_error)?;
        transaction
            .execute(
                "INSERT INTO capture_metadata VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    id,
                    kind,
                    input.thread_id,
                    input.device_id,
                    input.archive_at_ms
                ],
            )
            .map_err(storage_error)?;
        transaction
            .execute(
                "INSERT INTO source_sensitivity VALUES (?1, ?2)",
                params![id, level],
            )
            .map_err(storage_error)?;
        for source in evidence {
            transaction
                .execute(
                    "INSERT OR IGNORE INTO source_derivation (output_id, input_id) VALUES (?1, ?2)",
                    params![id, source],
                )
                .map_err(storage_error)?;
        }
        if let Some(details) = details {
            envelope::insert_details(&transaction, &id, details)?;
        }
        if let Some(admission) = admission {
            transaction
                .execute(
                    "INSERT INTO source_fingerprints VALUES (?1, ?2)",
                    params![id, admission.fingerprint.to_ascii_lowercase()],
                )
                .map_err(storage_error)?;
        }
        if input.extract && level < 2 {
            transaction
                .execute("INSERT INTO extraction_queue VALUES (?1, 0, NULL)", [&id])
                .map_err(storage_error)?;
        }
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }

    pub fn pending_extractions(&self, limit: u32) -> Result<Vec<CapturedSource>, MemoryError> {
        validate_limit(limit)?;
        let connection = self.lock()?;
        let mut query = connection.prepare(
            "SELECT source.id, source.content, COALESCE(source.occurred_at_ms, source.recorded_at_ms)
             FROM extraction_queue AS queue JOIN visible_sources AS source ON source.id = queue.source_id
             JOIN capture_metadata AS metadata ON metadata.source_id = source.id
             JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
             WHERE queue.completed_at_ms IS NULL AND queue.retry_at_ms <= ?1
               AND sensitivity.level < 2
               AND (metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?1)
             ORDER BY source.recorded_at_ms, source.id LIMIT ?2",
        ).map_err(storage_error)?;
        query
            .query_map(params![now_ms()?, limit], captured)
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)
    }

    pub fn defer_extraction(&self, source_id: String, retry_at_ms: i64) -> Result<(), MemoryError> {
        self.lock()?.execute(
            "UPDATE extraction_queue SET retry_at_ms = ?2 WHERE source_id = ?1 AND completed_at_ms IS NULL",
            params![source_id, retry_at_ms],
        ).map_err(storage_error)?;
        Ok(())
    }

    pub fn complete_extraction(
        &self,
        source_id: String,
        producer: String,
        claims: Vec<ExtractedClaim>,
    ) -> Result<bool, MemoryError> {
        validate_text("extraction producer", &producer, 512)?;
        if claims.len() > 32 {
            return Err(MemoryError::InvalidInput(
                "an extraction may contain at most 32 claims".into(),
            ));
        }
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let changed = transaction
            .execute(
                "UPDATE extraction_queue SET completed_at_ms = ?2
             WHERE source_id IN (
                 SELECT source.id FROM visible_sources AS source
                 JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
                 WHERE source.id = ?1 AND sensitivity.level < 2
             ) AND completed_at_ms IS NULL",
                params![source_id, now_ms()?],
            )
            .map_err(storage_error)?;
        if changed == 0 {
            return Ok(false);
        }
        let mut provisional = HashMap::new();
        for candidate in claims {
            let subject_id = provisional_entity(
                &transaction,
                &mut provisional,
                &source_id,
                candidate.subject,
            )?;
            let (value_entity_id, value_text) = match candidate.value {
                ExtractedValue::Entity { entity } => (
                    Some(provisional_entity(
                        &transaction,
                        &mut provisional,
                        &source_id,
                        entity,
                    )?),
                    None,
                ),
                ExtractedValue::Text { content } => (None, Some(content)),
            };
            let id = insert_statement(
                &transaction,
                StatementInput {
                    subject_id,
                    property: candidate.property,
                    value_text,
                    value_entity_id,
                    source_id: source_id.clone(),
                    confidence: candidate.confidence,
                    valid_from_ms: candidate.valid_from_ms,
                },
            )?;
            transaction
                .execute(
                    "INSERT INTO extraction_provenance VALUES (?1, ?2)",
                    params![id, producer],
                )
                .map_err(storage_error)?;
        }
        transaction.commit().map_err(storage_error)?;
        Ok(true)
    }

    pub fn pending_daily_summary(
        &self,
        before_ms: i64,
        limit: u32,
    ) -> Result<Vec<CapturedSource>, MemoryError> {
        validate_limit(limit)?;
        let connection = self.lock()?;
        let mut query = connection.prepare(
            "SELECT source.id, source.content, COALESCE(source.occurred_at_ms, source.recorded_at_ms)
             FROM visible_sources AS source JOIN capture_metadata AS metadata ON metadata.source_id = source.id
             JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
             WHERE metadata.kind IN ('message', 'action') AND sensitivity.level < 2
               AND COALESCE(source.occurred_at_ms, source.recorded_at_ms) < ?1
               AND (metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?2)
               AND NOT EXISTS (SELECT 1 FROM daily_summary_inputs WHERE source_id = source.id)
             ORDER BY 3, source.id LIMIT ?3",
        ).map_err(storage_error)?;
        let candidates = query
            .query_map(params![before_ms, now_ms()?, limit], captured)
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)?;
        let day = candidates
            .first()
            .map(|source| source.occurred_at_ms.div_euclid(DAY_MS));
        Ok(candidates
            .into_iter()
            .take_while(|source| Some(source.occurred_at_ms.div_euclid(DAY_MS)) == day)
            .collect())
    }

    pub fn complete_daily_summary(
        &self,
        content: String,
        inputs: Vec<String>,
        day_start_ms: i64,
    ) -> Result<String, MemoryError> {
        validate_text("summary", &content, 32_000)?;
        if inputs.is_empty() || inputs.len() > 100 || day_start_ms.rem_euclid(DAY_MS) != 0 {
            return Err(MemoryError::InvalidInput(
                "expected 1–100 sources for one UTC day".into(),
            ));
        }
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let id = insert_source(&transaction, &content, "summary", None, Some(day_start_ms))?;
        for source in inputs {
            let allowed = transaction
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM visible_sources
                 JOIN capture_metadata ON capture_metadata.source_id = visible_sources.id
                 JOIN sensitive_sources ON sensitive_sources.source_id = visible_sources.id
                 WHERE visible_sources.id = ?1 AND sensitive_sources.level < 2
                   AND capture_metadata.kind IN ('message', 'action')
                   AND COALESCE(occurred_at_ms, recorded_at_ms) >= ?2
                   AND COALESCE(occurred_at_ms, recorded_at_ms) < ?3
                   AND NOT EXISTS (SELECT 1 FROM daily_summary_inputs WHERE source_id = ?1))",
                    params![source, day_start_ms, day_start_ms.saturating_add(DAY_MS)],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(storage_error)?;
            if !allowed {
                return Err(MemoryError::InvalidInput(
                    "a summary input is unavailable or already summarized".into(),
                ));
            }
            transaction
                .execute(
                    "INSERT INTO source_derivation VALUES (?1, ?2)",
                    params![id, source],
                )
                .map_err(storage_error)?;
            transaction
                .execute(
                    "INSERT INTO daily_summary_inputs VALUES (?1, ?2)",
                    params![source, id],
                )
                .map_err(storage_error)?;
        }
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }
}

fn captured(row: &rusqlite::Row<'_>) -> rusqlite::Result<CapturedSource> {
    Ok(CapturedSource {
        id: row.get(0)?,
        content: row.get(1)?,
        occurred_at_ms: row.get(2)?,
    })
}

fn provisional_entity(
    transaction: &Transaction<'_>,
    cache: &mut HashMap<(String, String), String>,
    source: &str,
    candidate: EntityCandidate,
) -> Result<String, MemoryError> {
    let key = (
        candidate.kind.trim().to_owned(),
        candidate.name.trim().to_owned(),
    );
    if let Some(id) = cache.get(&key) {
        return Ok(id.clone());
    }
    require_id(transaction, "sources", source)?;
    let id = insert_entity(transaction, &key.0, &key.1)?;
    transaction
        .execute(
            "INSERT INTO extracted_entities VALUES (?1, ?2)",
            params![id, source],
        )
        .map_err(storage_error)?;
    cache.insert(key, id.clone());
    Ok(id)
}
