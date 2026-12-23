use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use crate::{
    Correction, MemoryError, MemoryStore, MemoryTime, StatementInput, TimePrecision,
    apply_correction, envelope::validate_time, insert_statement, require_id, storage_error,
    validate_text,
};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS kind_definitions (
    kind TEXT NOT NULL,
    version INTEGER NOT NULL,
    PRIMARY KEY (kind, version)
);
CREATE TABLE IF NOT EXISTS kind_properties (
    kind TEXT NOT NULL,
    version INTEGER NOT NULL,
    property TEXT NOT NULL,
    value_kind TEXT NOT NULL,
    PRIMARY KEY (kind, version, property),
    FOREIGN KEY (kind, version) REFERENCES kind_definitions(kind, version)
);
CREATE TABLE IF NOT EXISTS typed_claims (
    statement_id TEXT PRIMARY KEY NOT NULL REFERENCES statements(id) ON DELETE CASCADE,
    kind_version INTEGER NOT NULL,
    value_kind TEXT NOT NULL,
    quantity REAL,
    unit TEXT,
    value_start_ms INTEGER,
    value_end_ms INTEGER,
    value_precision TEXT,
    value_zone TEXT,
    valid_end_ms INTEGER,
    valid_precision TEXT,
    valid_zone TEXT
);
CREATE TABLE IF NOT EXISTS claim_list_items (
    statement_id TEXT NOT NULL REFERENCES typed_claims(statement_id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    item TEXT NOT NULL,
    PRIMARY KEY (statement_id, position)
);
CREATE TABLE IF NOT EXISTS claim_qualifiers (
    statement_id TEXT NOT NULL REFERENCES typed_claims(statement_id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    value TEXT,
    reference_id TEXT REFERENCES statements(id) ON DELETE CASCADE,
    CHECK ((value IS NULL) != (reference_id IS NULL)),
    PRIMARY KEY (statement_id, name)
);";

#[derive(uniffi::Enum)]
pub enum ValueKind {
    Text,
    Entity,
    List,
    Quantity,
    Time,
}

impl ValueKind {
    fn name(&self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Entity => "entity",
            Self::List => "list",
            Self::Quantity => "quantity",
            Self::Time => "time",
        }
    }
}

#[derive(uniffi::Record)]
pub struct PropertyDefinition {
    pub name: String,
    pub value_kind: ValueKind,
}

#[derive(uniffi::Record)]
pub struct KindDefinition {
    pub kind: String,
    pub version: u32,
    pub properties: Vec<PropertyDefinition>,
}

#[derive(uniffi::Enum)]
pub enum ClaimValue {
    Text { content: String },
    Entity { id: String },
    List { items: Vec<String> },
    Quantity { amount: f64, unit: String },
    Time { time: MemoryTime },
    Unknown,
    NoValue,
}

#[derive(uniffi::Record)]
pub struct Qualifier {
    pub name: String,
    pub value: Option<String>,
    pub statement_id: Option<String>,
}

#[derive(uniffi::Record)]
pub struct TypedClaim {
    pub subject_id: String,
    pub property: String,
    pub kind_version: u32,
    pub value: ClaimValue,
    pub source_id: String,
    pub confidence: f64,
    pub valid: Option<MemoryTime>,
    pub qualifiers: Vec<Qualifier>,
}

#[derive(uniffi::Record)]
pub struct ClaimProvenance {
    pub source_ids: Vec<String>,
    pub extraction_model: Option<String>,
}

#[uniffi::export]
impl MemoryStore {
    pub fn register_kind(&self, definition: KindDefinition) -> Result<(), MemoryError> {
        validate_text("entity kind", &definition.kind, 128)?;
        if definition.version == 0
            || definition.properties.is_empty()
            || definition.properties.len() > 100
        {
            return Err(MemoryError::InvalidInput(
                "provide a version and 1–100 properties".into(),
            ));
        }
        let mut names = std::collections::HashSet::new();
        for property in &definition.properties {
            validate_text("property name", &property.name, 256)?;
            if !names.insert(&property.name) {
                return Err(MemoryError::InvalidInput(
                    "duplicate property definition".into(),
                ));
            }
        }
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let exists = transaction
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM kind_definitions WHERE kind = ?1 AND version = ?2)",
                params![definition.kind, definition.version],
                |row| row.get::<_, bool>(0),
            )
            .map_err(storage_error)?;
        if exists {
            return Err(MemoryError::InvalidInput(
                "this kind version is already registered".into(),
            ));
        }
        transaction
            .execute(
                "INSERT INTO kind_definitions VALUES (?1, ?2)",
                params![definition.kind, definition.version],
            )
            .map_err(storage_error)?;
        for property in definition.properties {
            transaction
                .execute(
                    "INSERT INTO kind_properties VALUES (?1, ?2, ?3, ?4)",
                    params![
                        definition.kind,
                        definition.version,
                        property.name,
                        property.value_kind.name()
                    ],
                )
                .map_err(storage_error)?;
        }
        transaction.commit().map_err(storage_error)
    }

    pub fn assert_typed_statement(&self, claim: TypedClaim) -> Result<String, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let id = insert_typed(&transaction, claim)?;
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }

    pub fn replace_typed_statement(
        &self,
        old_id: String,
        replacement: TypedClaim,
        correction: Correction,
    ) -> Result<String, MemoryError> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let id = insert_typed(&transaction, replacement)?;
        apply_correction(&transaction, &old_id, &id, correction)?;
        transaction.commit().map_err(storage_error)?;
        Ok(id)
    }

    pub fn claim_provenance(&self, id: String) -> Result<ClaimProvenance, MemoryError> {
        let connection = self.lock()?;
        let extraction_model = connection.query_row(
            "SELECT producer FROM visible_statements LEFT JOIN extraction_provenance ON statement_id = id
             WHERE id = ?1",
            [&id], |row| row.get(0),
        ).optional().map_err(storage_error)?
            .ok_or_else(|| MemoryError::NotFound("statement is unavailable".into()))?;
        let source_ids = connection
            .prepare(
                "SELECT evidence.source_id FROM statement_evidence AS evidence
             JOIN visible_sources AS source ON source.id = evidence.source_id
             WHERE evidence.statement_id = ?1 ORDER BY evidence.source_id",
            )
            .map_err(storage_error)?
            .query_map([id], |row| row.get(0))
            .map_err(storage_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage_error)?;
        Ok(ClaimProvenance {
            source_ids,
            extraction_model,
        })
    }

    pub fn typed_statement(&self, id: String) -> Result<TypedClaim, MemoryError> {
        let connection = self.lock()?;
        type Header = (String, String, String, f64, u32, String);
        type Scalar = (Option<String>, Option<String>, Option<f64>, Option<String>);
        let (header, scalar, value_time, valid): (Header, Scalar, StoredTime, StoredTime) = connection.query_row(
            "SELECT claim.subject_id, claim.property, claim.source_id, claim.confidence,
                    typed.kind_version, typed.value_kind, claim.value_text, claim.value_entity_id, typed.quantity, typed.unit,
                    typed.value_start_ms, typed.value_end_ms, typed.value_precision, typed.value_zone,
                    claim.valid_from_ms, typed.valid_end_ms, typed.valid_precision, typed.valid_zone
             FROM visible_statements AS claim JOIN typed_claims AS typed ON typed.statement_id = claim.id
             WHERE claim.id = ?1",
            [&id], |row| Ok((
                (row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?),
                (row.get(6)?, row.get(7)?, row.get(8)?, row.get(9)?),
                (row.get(10)?, row.get(11)?, row.get(12)?, row.get(13)?),
                (row.get(14)?, row.get(15)?, row.get(16)?, row.get(17)?),
            )),
        ).optional().map_err(storage_error)?
            .ok_or_else(|| MemoryError::NotFound("typed statement is unavailable".into()))?;
        let (subject_id, property, source_id, confidence, kind_version, kind) = header;
        let invalid =
            || MemoryError::Storage("stored statement does not match its value type".into());
        let value = match kind.as_str() {
            "text" => ClaimValue::Text {
                content: scalar.0.ok_or_else(invalid)?,
            },
            "entity" => ClaimValue::Entity {
                id: scalar.1.ok_or_else(invalid)?,
            },
            "quantity" => ClaimValue::Quantity {
                amount: scalar.2.ok_or_else(invalid)?,
                unit: scalar.3.ok_or_else(invalid)?,
            },
            "time" => ClaimValue::Time {
                time: unpack_time(value_time)?.ok_or_else(invalid)?,
            },
            "list" => {
                let items = connection.prepare(
                    "SELECT item FROM claim_list_items WHERE statement_id = ?1 ORDER BY position",
                ).map_err(storage_error)?.query_map([&id], |row| row.get(0))
                    .map_err(storage_error)?.collect::<Result<Vec<_>, _>>().map_err(storage_error)?;
                ClaimValue::List { items }
            }
            "unknown" => ClaimValue::Unknown,
            "no_value" => ClaimValue::NoValue,
            _ => return Err(invalid()),
        };
        let qualifiers = connection.prepare(
            "SELECT name, value, reference_id FROM claim_qualifiers
             WHERE statement_id = ?1 AND (reference_id IS NULL OR reference_id IN (SELECT id FROM visible_statements))
             ORDER BY name",
        ).map_err(storage_error)?.query_map([id], |row| Ok(Qualifier {
            name: row.get(0)?, value: row.get(1)?, statement_id: row.get(2)?,
        })).map_err(storage_error)?.collect::<Result<Vec<_>, _>>().map_err(storage_error)?;
        Ok(TypedClaim {
            subject_id,
            property,
            kind_version,
            value,
            source_id,
            confidence,
            valid: unpack_time(valid)?,
            qualifiers,
        })
    }
}

type StoredTime = (Option<i64>, Option<i64>, Option<String>, Option<String>);

fn unpack_time(value: StoredTime) -> Result<Option<MemoryTime>, MemoryError> {
    let (start_ms, end_ms, precision, zone) = value;
    precision
        .map(|name| {
            Ok(MemoryTime {
                start_ms,
                end_ms,
                precision: TimePrecision::parse(&name)?,
                zone,
            })
        })
        .transpose()
}

fn insert_typed(transaction: &Transaction<'_>, claim: TypedClaim) -> Result<String, MemoryError> {
    require_id(transaction, "entities", &claim.subject_id)?;
    let expected: String = transaction
        .query_row(
            "SELECT properties.value_kind FROM visible_entities AS entity
         JOIN kind_properties AS properties ON properties.kind = entity.kind
         WHERE entity.id = ?1 AND properties.version = ?2 AND properties.property = ?3",
            params![claim.subject_id, claim.kind_version, claim.property],
            |row| row.get(0),
        )
        .optional()
        .map_err(storage_error)?
        .ok_or_else(|| {
            MemoryError::InvalidInput(
                "property is not declared for the supplied kind version".into(),
            )
        })?;
    let (kind, text, entity) = match &claim.value {
        ClaimValue::Text { content } => ("text", Some(content.clone()), None),
        ClaimValue::Entity { id } => ("entity", None, Some(id.clone())),
        ClaimValue::List { items } => {
            if items.is_empty() || items.len() > 32 {
                return Err(MemoryError::InvalidInput(
                    "a list must hold 1–32 values".into(),
                ));
            }
            for item in items {
                validate_text("list item", item, 1024)?;
            }
            ("list", Some(items.join("; ")), None)
        }
        ClaimValue::Quantity { amount, unit } => {
            validate_text("unit", unit, 128)?;
            if !amount.is_finite() {
                return Err(MemoryError::InvalidInput("quantity must be finite".into()));
            }
            ("quantity", Some(format!("{amount} {unit}")), None)
        }
        ClaimValue::Time { time } => {
            validate_time(time)?;
            let label = match (time.start_ms, time.end_ms) {
                (Some(start), Some(end)) => format!("{start} to {end}"),
                (Some(start), None) => start.to_string(),
                (None, Some(end)) => format!("until {end}"),
                (None, None) => "unknown time".into(),
            };
            ("time", Some(label), None)
        }
        ClaimValue::Unknown => ("unknown", Some("unknown value".into()), None),
        ClaimValue::NoValue => ("no_value", Some("no value".into()), None),
    };
    if kind != expected && !matches!(kind, "unknown" | "no_value") {
        return Err(MemoryError::InvalidInput(
            "value does not match the property type".into(),
        ));
    }
    if let Some(valid) = &claim.valid {
        validate_time(valid)?;
    }
    let valid_from_ms = claim.valid.as_ref().and_then(|time| time.start_ms);
    let valid_until_ms = claim.valid.as_ref().and_then(|time| time.end_ms);
    let id = insert_statement(
        transaction,
        StatementInput {
            subject_id: claim.subject_id,
            property: claim.property,
            value_text: text,
            value_entity_id: entity,
            source_id: claim.source_id,
            confidence: claim.confidence,
            valid_from_ms,
        },
    )?;
    let (quantity, unit) = if let ClaimValue::Quantity { amount, unit } = &claim.value {
        (Some(amount), Some(unit))
    } else {
        (None, None)
    };
    let (start, end, precision, zone) = if let ClaimValue::Time { time } = &claim.value {
        (
            time.start_ms,
            time.end_ms,
            Some(time.precision.name()),
            time.zone.as_deref(),
        )
    } else {
        (None, None, None, None)
    };
    transaction
        .execute(
            "INSERT INTO typed_claims VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                id,
                claim.kind_version,
                kind,
                quantity,
                unit,
                start,
                end,
                precision,
                zone,
                valid_until_ms,
                claim.valid.as_ref().map(|time| time.precision.name()),
                claim.valid.as_ref().and_then(|time| time.zone.as_deref())
            ],
        )
        .map_err(storage_error)?;
    if let ClaimValue::List { items } = claim.value {
        for (position, item) in items.into_iter().enumerate() {
            transaction
                .execute(
                    "INSERT INTO claim_list_items VALUES (?1, ?2, ?3)",
                    params![id, position as u32, item],
                )
                .map_err(storage_error)?;
        }
    }
    if claim.qualifiers.len() > 32 {
        return Err(MemoryError::InvalidInput(
            "a claim may have at most 32 qualifiers".into(),
        ));
    }
    let mut names = std::collections::HashSet::new();
    for qualifier in claim.qualifiers {
        validate_text("qualifier name", &qualifier.name, 256)?;
        if !names.insert(qualifier.name.clone())
            || qualifier.value.is_some() == qualifier.statement_id.is_some()
        {
            return Err(MemoryError::InvalidInput(
                "expected unique qualifiers with exactly one value".into(),
            ));
        }
        if let Some(value) = &qualifier.value {
            validate_text("qualifier", value, 1024)?;
        }
        if let Some(reference) = &qualifier.statement_id {
            let visible: bool = transaction
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM visible_statements WHERE id = ?1)",
                    [reference],
                    |row| row.get(0),
                )
                .map_err(storage_error)?;
            if reference == &id || !visible {
                return Err(MemoryError::InvalidInput(
                    "qualifier must refer to an existing visible statement".into(),
                ));
            }
        }
        transaction
            .execute(
                "INSERT INTO claim_qualifiers VALUES (?1, ?2, ?3, ?4)",
                params![id, qualifier.name, qualifier.value, qualifier.statement_id],
            )
            .map_err(storage_error)?;
    }
    Ok(id)
}
