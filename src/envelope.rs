use rusqlite::{OptionalExtension, Transaction, params};

use crate::{MemoryError, require_id, storage_error, validate_text};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS source_context_details (
    source_id TEXT PRIMARY KEY NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    end_ms INTEGER,
    precision TEXT,
    zone TEXT,
    place_id TEXT REFERENCES entities(id) ON DELETE SET NULL,
    reference TEXT,
    fingerprint TEXT
);
CREATE INDEX IF NOT EXISTS source_context_place ON source_context_details(place_id);
CREATE TABLE IF NOT EXISTS source_scopes (
    source_id TEXT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
    scope TEXT NOT NULL,
    PRIMARY KEY (source_id, scope)
);";

#[derive(uniffi::Enum)]
pub enum TimePrecision {
    Instant,
    Day,
    Week,
    Month,
    Year,
    Decade,
    Range,
    Unknown,
}

#[derive(uniffi::Record)]
pub struct MemoryTime {
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub precision: TimePrecision,
    pub zone: Option<String>,
}

#[derive(uniffi::Record)]
pub struct SourceDetails {
    pub occurred: Option<MemoryTime>,
    pub place_id: Option<String>,
    pub scopes: Vec<String>,
    pub reference: Option<String>,
    pub fingerprint: Option<String>,
}

impl TimePrecision {
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Instant => "instant",
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
            Self::Year => "year",
            Self::Decade => "decade",
            Self::Range => "range",
            Self::Unknown => "unknown",
        }
    }

    pub(super) fn parse(value: &str) -> Result<Self, MemoryError> {
        match value {
            "instant" => Ok(Self::Instant),
            "day" => Ok(Self::Day),
            "week" => Ok(Self::Week),
            "month" => Ok(Self::Month),
            "year" => Ok(Self::Year),
            "decade" => Ok(Self::Decade),
            "range" => Ok(Self::Range),
            "unknown" => Ok(Self::Unknown),
            _ => Err(MemoryError::Storage(
                "source has invalid time precision".into(),
            )),
        }
    }
}

pub(super) fn validate_time(at: &MemoryTime) -> Result<(), MemoryError> {
    let valid = match (&at.precision, at.start_ms, at.end_ms) {
        (TimePrecision::Unknown, None, None) | (TimePrecision::Instant, Some(_), None) => true,
        (TimePrecision::Range, left, right) => match (left, right) {
            (Some(start), Some(end)) => start < end,
            (Some(_), None) | (None, Some(_)) => true,
            (None, None) => false,
        },
        (TimePrecision::Instant | TimePrecision::Unknown, _, _) => false,
        (_, Some(start), Some(end)) => start < end,
        _ => false,
    };
    if !valid {
        return Err(MemoryError::InvalidInput(
            "time bounds do not match the stated precision".into(),
        ));
    }
    if let Some(zone) = &at.zone {
        validate_text("time zone", zone, 128)?;
        if !zone
            .bytes()
            .all(|item| item.is_ascii_alphanumeric() || b"/_+-".contains(&item))
        {
            return Err(MemoryError::InvalidInput(
                "invalid time-zone identifier".into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn insert_details(
    transaction: &Transaction<'_>,
    id: &str,
    details: SourceDetails,
) -> Result<(), MemoryError> {
    if let Some(place) = &details.place_id {
        require_id(transaction, "entities", place)?;
        let is_place: bool = transaction
            .query_row(
                "SELECT kind = 'place' FROM entities WHERE id = ?1",
                [place],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        if !is_place {
            return Err(MemoryError::InvalidInput(
                "place must refer to a place entity".into(),
            ));
        }
    }
    if let Some(reference) = &details.reference {
        validate_text("source reference", reference, 4096)?;
    }
    if let Some(fingerprint) = &details.fingerprint {
        validate_text("source fingerprint", fingerprint, 256)?;
        if details.reference.is_none() {
            return Err(MemoryError::InvalidInput(
                "a fingerprint requires a reference".into(),
            ));
        }
    }
    if details.scopes.len() > 32 {
        return Err(MemoryError::InvalidInput(
            "a source may belong to at most 32 scopes".into(),
        ));
    }
    let (end, precision, zone) = details.occurred.as_ref().map_or((None, None, None), |at| {
        (at.end_ms, Some(at.precision.name()), at.zone.as_deref())
    });
    transaction
        .execute(
            "INSERT INTO source_context_details VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                id,
                end,
                precision,
                zone,
                details.place_id,
                details.reference,
                details.fingerprint
            ],
        )
        .map_err(storage_error)?;
    for scope in details.scopes {
        validate_text("scope", &scope, 256)?;
        transaction
            .execute(
                "INSERT OR IGNORE INTO source_scopes VALUES (?1, ?2)",
                params![id, scope],
            )
            .map_err(storage_error)?;
    }
    Ok(())
}

type StoredDetails = (
    Option<i64>,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub(super) fn details(
    connection: &rusqlite::Connection,
    id: &str,
) -> Result<Option<SourceDetails>, MemoryError> {
    let row: Option<StoredDetails> = connection.query_row(
        "SELECT source.occurred_at_ms, detail.end_ms, detail.precision, detail.zone,
                place.id, detail.reference, detail.fingerprint
         FROM visible_sources AS source JOIN source_context_details AS detail ON detail.source_id = source.id
         LEFT JOIN visible_entities AS place ON place.id = detail.place_id
         WHERE source.id = ?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)),
    ).optional().map_err(storage_error)?;
    let Some((start_ms, end_ms, precision, zone, place_id, reference, fingerprint)) = row else {
        return Ok(None);
    };
    let occurred = if let Some(value) = precision {
        Some(MemoryTime {
            start_ms,
            end_ms,
            precision: TimePrecision::parse(&value)?,
            zone,
        })
    } else {
        None
    };
    let scopes = connection
        .prepare("SELECT scope FROM source_scopes WHERE source_id = ?1 ORDER BY scope")
        .map_err(storage_error)?
        .query_map([id], |row| row.get(0))
        .map_err(storage_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(storage_error)?;
    Ok(Some(SourceDetails {
        occurred,
        place_id,
        scopes,
        reference,
        fingerprint,
    }))
}
