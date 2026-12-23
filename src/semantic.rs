use std::collections::HashMap;

use rusqlite::{Connection, params};

use crate::{
    MemoryError, MemoryStore, capture::CapturedSource, now_ms, storage_error, validate_limit,
    validate_text,
};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS source_embeddings (
    source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    model TEXT NOT NULL,
    vector BLOB NOT NULL,
    PRIMARY KEY (source_id, model)
);";

#[derive(uniffi::Record)]
pub struct QueryEmbedding {
    pub model: String,
    pub values: Vec<f32>,
}

#[uniffi::export]
impl MemoryStore {
    pub fn pending_embeddings(
        &self,
        model: String,
        limit: u32,
    ) -> Result<Vec<CapturedSource>, MemoryError> {
        validate_limit(limit)?;
        validate_text("embedding model", &model, 512)?;
        let connection = self.lock()?;
        let mut query = connection.prepare(
            "SELECT source.id, source.content, COALESCE(source.occurred_at_ms, source.recorded_at_ms)
             FROM visible_sources AS source
             LEFT JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
             LEFT JOIN capture_metadata AS metadata ON metadata.source_id = source.id
             WHERE COALESCE(sensitivity.level, 0) < 2
               AND (metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?3)
               AND NOT EXISTS (SELECT 1 FROM source_embeddings WHERE source_id = source.id AND model = ?1)
             ORDER BY source.recorded_at_ms DESC, source.id LIMIT ?2",
        ).map_err(storage_error)?;
        query
            .query_map(params![model, limit, now_ms()?], |row| {
                Ok(CapturedSource {
                    id: row.get(0)?,
                    content: row.get(1)?,
                    occurred_at_ms: row.get(2)?,
                })
            })
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)
    }

    pub fn index_embedding(
        &self,
        source_id: String,
        embedding: QueryEmbedding,
    ) -> Result<bool, MemoryError> {
        validate_text("embedding model", &embedding.model, 512)?;
        let values = normalized(&embedding.values)?;
        let encoded = values
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<_>>();
        let count = self
            .lock()?
            .execute(
                "INSERT INTO source_embeddings (source_id, model, vector)
             SELECT source.id, ?2, ?3 FROM visible_sources AS source
             LEFT JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
             WHERE source.id = ?1 AND COALESCE(sensitivity.level, 0) < 2
             ON CONFLICT(source_id, model) DO UPDATE SET vector = excluded.vector",
                params![source_id, embedding.model, encoded],
            )
            .map_err(storage_error)?;
        Ok(count != 0)
    }
}

pub(super) fn similar_sources(
    connection: &Connection,
    embedding: QueryEmbedding,
    max_level: i32,
    limit: usize,
    byte_limit: u32,
    include_archived: bool,
) -> Result<Vec<String>, MemoryError> {
    validate_text("embedding model", &embedding.model, 512)?;
    let values = normalized(&embedding.values)?;
    let mut query = connection
        .prepare(
            "SELECT source.id, embedding.vector FROM source_embeddings AS embedding
         JOIN visible_sources AS source ON source.id = embedding.source_id
         LEFT JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
         LEFT JOIN capture_metadata AS metadata ON metadata.source_id = source.id
         WHERE embedding.model = ?1 AND length(embedding.vector) = ?2
           AND COALESCE(sensitivity.level, 0) <= ?3
           AND (?6 OR metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?4)
           AND length(CAST(source.content AS BLOB)) <= ?5
         ORDER BY source.recorded_at_ms DESC, source.id LIMIT 2000",
        )
        .map_err(storage_error)?;
    let rows = query
        .query_map(
            params![
                embedding.model,
                (values.len() * 4) as u32,
                max_level,
                now_ms()?,
                byte_limit,
                include_archived
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .map_err(storage_error)?;
    let mut scores = Vec::new();
    for row in rows {
        let (id, encoded) = row.map_err(storage_error)?;
        let score: f32 = values
            .iter()
            .zip(encoded.chunks_exact(4))
            .map(|(value, bytes)| {
                value * f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
            })
            .sum();
        if score >= 0.35 {
            scores.push((id, score));
        }
    }
    scores.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(scores.into_iter().take(limit).map(|(id, _)| id).collect())
}

pub(super) fn fuse(lexical: Vec<String>, graph: Vec<String>, semantic: Vec<String>) -> Vec<String> {
    let mut scores: HashMap<String, f64> = HashMap::new();
    for (weight, ids) in [(1.0, lexical), (0.8, graph), (0.9, semantic)] {
        for (rank, id) in ids.into_iter().enumerate() {
            *scores.entry(id).or_default() += weight / (20.0 + rank as f64);
        }
    }
    let mut ranked = scores.into_iter().collect::<Vec<_>>();
    ranked.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.into_iter().map(|(id, _)| id).collect()
}

pub(super) fn graph_sources(
    connection: &Connection,
    match_query: &str,
    max_level: i32,
    limit: u32,
    byte_limit: u32,
    include_archived: bool,
) -> Result<Vec<String>, MemoryError> {
    let mut query = connection.prepare(
        "WITH matches AS (
             SELECT record_id, record_kind FROM memory_search
             WHERE memory_search MATCH ?1 AND record_kind IN ('entity', 'statement')
         )
         SELECT source.id FROM matches
         JOIN visible_statements AS claim
             ON (matches.record_kind = 'statement' AND claim.id = matches.record_id)
             OR (matches.record_kind = 'entity' AND matches.record_id IN (claim.subject_id, claim.value_entity_id))
         LEFT JOIN statement_corrections AS correction ON correction.statement_id = claim.id
         JOIN statement_evidence AS evidence ON evidence.statement_id = claim.id
         JOIN visible_sources AS source ON source.id = evidence.source_id
         LEFT JOIN sensitive_sources AS sensitivity ON sensitivity.source_id = source.id
         LEFT JOIN capture_metadata AS metadata ON metadata.source_id = source.id
         WHERE COALESCE(correction.rejected, 0) = 0 AND COALESCE(sensitivity.level, 0) <= ?2
           AND length(CAST(source.content AS BLOB)) <= ?3
           AND (?6 OR metadata.archive_at_ms IS NULL OR metadata.archive_at_ms > ?4)
         GROUP BY source.id
         ORDER BY COUNT(DISTINCT claim.id) DESC, COALESCE(source.occurred_at_ms, source.recorded_at_ms) DESC,
                  source.id DESC LIMIT ?5",
    ).map_err(storage_error)?;
    query
        .query_map(
            params![
                match_query,
                max_level,
                byte_limit,
                now_ms()?,
                limit,
                include_archived
            ],
            |row| row.get(0),
        )
        .map_err(storage_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(storage_error)
}

fn normalized(values: &[f32]) -> Result<Vec<f32>, MemoryError> {
    if values.is_empty() || values.len() > 4096 || values.iter().any(|value| !value.is_finite()) {
        return Err(MemoryError::InvalidInput(
            "embedding must have 1–4096 finite dimensions".into(),
        ));
    }
    let norm = values
        .iter()
        .map(|value| f64::from(*value).powi(2))
        .sum::<f64>()
        .sqrt();
    if norm == 0.0 {
        return Err(MemoryError::InvalidInput(
            "embedding must be nonzero".into(),
        ));
    }
    Ok(values
        .iter()
        .map(|value| (f64::from(*value) / norm) as f32)
        .collect())
}
