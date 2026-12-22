use rusqlite::{OptionalExtension, TransactionBehavior, params};

use crate::{MemoryError, MemoryStore, storage_error, uuid_v7, validate_limit, validate_text};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS reminders (
    id TEXT PRIMARY KEY NOT NULL,
    message TEXT NOT NULL,
    due_at_ms INTEGER,
    event_key TEXT,
    matched_at_ms INTEGER,
    acknowledged_at_ms INTEGER,
    CHECK ((due_at_ms IS NULL) != (event_key IS NULL))
);
CREATE INDEX IF NOT EXISTS reminders_due ON reminders(due_at_ms)
    WHERE matched_at_ms IS NULL AND due_at_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS reminders_event ON reminders(event_key)
    WHERE matched_at_ms IS NULL AND event_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS reminder_events (
    id TEXT PRIMARY KEY NOT NULL,
    event_key TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL
);";

#[derive(uniffi::Enum)]
pub enum ReminderTrigger {
    Time { due_at_ms: i64 },
    Event { key: String },
}

#[derive(uniffi::Record)]
pub struct ReadyReminder {
    pub id: String,
    pub message: String,
    pub matched_at_ms: i64,
}

#[uniffi::export]
impl MemoryStore {
    pub fn schedule_reminder(
        &self,
        message: String,
        trigger: ReminderTrigger,
    ) -> Result<String, MemoryError> {
        validate_text("message", &message, 4_000)?;
        let (due_at_ms, event_key) = match trigger {
            ReminderTrigger::Time { due_at_ms } => (Some(due_at_ms), None),
            ReminderTrigger::Event { key } => {
                validate_text("event key", &key, 256)?;
                (None, Some(key))
            }
        };
        let connection = self.lock()?;
        let id = uuid_v7(&connection)?;
        connection
            .execute(
                "INSERT INTO reminders (id, message, due_at_ms, event_key) VALUES (?1, ?2, ?3, ?4)",
                params![id, message, due_at_ms, event_key],
            )
            .map_err(storage_error)?;
        Ok(id)
    }

    pub fn match_reminder_event(
        &self,
        event_id: String,
        key: String,
        at_ms: i64,
    ) -> Result<u64, MemoryError> {
        validate_text("event id", &event_id, 256)?;
        validate_text("event key", &key, 256)?;
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        let recorded = transaction
            .query_row(
                "SELECT event_key, occurred_at_ms FROM reminder_events WHERE id = ?1",
                [&event_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()
            .map_err(storage_error)?;
        if let Some(recorded) = recorded {
            return if recorded == (key, at_ms) {
                Ok(0)
            } else {
                Err(MemoryError::InvalidInput(
                    "event id already refers to a different event".into(),
                ))
            };
        }
        transaction
            .execute(
                "INSERT INTO reminder_events (id, event_key, occurred_at_ms) VALUES (?1, ?2, ?3)",
                params![event_id, key, at_ms],
            )
            .map_err(storage_error)?;
        let changed = transaction
            .execute(
                "UPDATE reminders SET matched_at_ms = ?2
                 WHERE event_key = ?1 AND matched_at_ms IS NULL",
                params![key, at_ms],
            )
            .map_err(storage_error)?;
        transaction.commit().map_err(storage_error)?;
        Ok(changed as u64)
    }

    pub fn pending_reminders(
        &self,
        now_ms: i64,
        limit: u32,
    ) -> Result<Vec<ReadyReminder>, MemoryError> {
        validate_limit(limit)?;
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        transaction
            .execute(
                "UPDATE reminders SET matched_at_ms = due_at_ms
                 WHERE due_at_ms <= ?1 AND matched_at_ms IS NULL",
                [now_ms],
            )
            .map_err(storage_error)?;
        let pending = {
            let mut query = transaction
                .prepare(
                    "SELECT id, message, matched_at_ms FROM reminders
                     WHERE matched_at_ms IS NOT NULL AND acknowledged_at_ms IS NULL
                     ORDER BY matched_at_ms, id LIMIT ?1",
                )
                .map_err(storage_error)?;
            query
                .query_map([limit], |row| {
                    Ok(ReadyReminder {
                        id: row.get(0)?,
                        message: row.get(1)?,
                        matched_at_ms: row.get(2)?,
                    })
                })
                .map_err(storage_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(storage_error)?
        };
        transaction.commit().map_err(storage_error)?;
        Ok(pending)
    }

    pub fn acknowledge_reminder(&self, id: String, at_ms: i64) -> Result<(), MemoryError> {
        let connection = self.lock()?;
        let matched_at = connection
            .query_row(
                "SELECT matched_at_ms FROM reminders WHERE id = ?1",
                [&id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()
            .map_err(storage_error)?
            .ok_or_else(|| MemoryError::NotFound(format!("reminder {id}")))?;
        if matched_at.is_none_or(|matched| matched > at_ms) {
            return Err(MemoryError::InvalidInput(
                "reminder must have matched before acknowledgment".into(),
            ));
        }
        connection
            .execute(
                "UPDATE reminders SET acknowledged_at_ms = ?2
                 WHERE id = ?1 AND acknowledged_at_ms IS NULL",
                params![id, at_ms],
            )
            .map_err(storage_error)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::test_path;

    #[test]
    fn ready_reminders_survive_reopen_and_event_retries_do_not_duplicate_delivery_ids() {
        let path = test_path();
        let store = MemoryStore::open(path.clone()).unwrap();
        let timed = store
            .schedule_reminder("Call Sam".into(), ReminderTrigger::Time { due_at_ms: 10 })
            .unwrap();
        let event = store
            .schedule_reminder(
                "Ask Sam about the conference".into(),
                ReminderTrigger::Event {
                    key: "meeting".into(),
                },
            )
            .unwrap();
        assert!(store.pending_reminders(9, 10).unwrap().is_empty());
        assert_eq!(
            store
                .match_reminder_event("event-1".into(), "meeting".into(), 9)
                .unwrap(),
            1
        );
        drop(store);

        let reopened = MemoryStore::open(path.clone()).unwrap();
        reopened
            .schedule_reminder(
                "Wait for another meeting".into(),
                ReminderTrigger::Event {
                    key: "meeting".into(),
                },
            )
            .unwrap();
        assert_eq!(
            reopened
                .match_reminder_event("event-1".into(), "meeting".into(), 9)
                .unwrap(),
            0
        );
        let ready = reopened.pending_reminders(10, 10).unwrap();
        assert_eq!(ready.len(), 2);
        assert_eq!(ready[0].id, event);
        assert_eq!(ready[1].id, timed);
        reopened.acknowledge_reminder(event.clone(), 10).unwrap();
        reopened.acknowledge_reminder(event, 10).unwrap();
        let remaining = reopened.pending_reminders(10, 10).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, timed);
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }
}
