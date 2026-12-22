# Lorespan

Lorespan is an independent, local-first memory library. Roscoe is its first
planned consumer; other applications may use it without becoming part of
Lorespan.

The initial implementation is an early checkpoint, not a complete memory
system. It stores source records, entities and source-backed statements in a
local SQLite database, indexes their text with FTS5, and exposes the Rust API
through UniFFI.

## Requirements

- Rust toolchain
- Python 3 for the binding round-trip check

## Checks

```sh
cargo fmt --check
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
python3 tests/python_binding_roundtrip.py
```

The Python check builds the native library, generates a Python binding into
`target/`, then persists and recalls a source-backed claim across reopening the
database.

## Current limits

- The local record shape and operations are still evolving.
- Keyword recall, source timelines, entity history, time-based belief and
  correction are available. Semantic recall is not implemented.
- Forget requests hide records and their dependent summary text immediately
  and permit undo for 24 hours. Erasure removes expired records and their
  FTS entries from the managed database while preserving independent evidence.
  This does not erase backups, snapshots or external copies.
- Time and exact-event reminders have a durable pending queue. Consumers must
  deliver using the reminder ID as their idempotency key before acknowledging.
- Source briefings enforce sensitivity and track possible external disclosure.
  A consumer must schedule extraction, generate or rebuild summaries, and
  connect reminder delivery. Those services are not part of this library.
- Cloud storage, synchronization, tiering and agent integrations are out of
  scope for the first local implementation.

## License

[Apache License 2.0](LICENSE).
