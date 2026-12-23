# Lorespan

Lorespan is an independent, local-first memory library. Roscoe is its first
planned consumer; other applications may use it without becoming part of
Lorespan.

Lorespan stores original sources separately from entities and timed,
evidence-backed statements. It uses bundled SQLite with FTS5 and exports
memory operations through Rust and UniFFI. It does not call models or other
services. The API and on-disk schema are still in development.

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
database. The desktop CI matrix runs the check on macOS, Windows and Linux.
On macOS it also compiles and runs the same persistence check through Swift.

## Local operations

- Capture includes replay IDs, provenance, source scopes and time precision.
  Consumers can define versioned kinds with typed properties, attach
  qualifiers, and confirm or separate identity links without merging records.
- Recall combines FTS5, links to statement evidence, and optional
  caller-supplied embeddings. Owner timeline queries can filter by time,
  entity or scope. The vector scan is bounded to the 2,000 most recent
  eligible indexed sources for that model; it is not a vector database.
- The store queues capture for extraction, tracks summary inputs, and
  preserves history when claims are corrected. Consumers supply the models,
  decide what to submit, and schedule background work.
- Time and exact-event reminders stay pending across restarts. Deliver using
  the reminder ID as the idempotency key, then acknowledge it. When a reminder
  has source evidence, hiding or erasing the source also affects its delivery.
- Source briefings enforce sensitivity. Explicit, selected disclosure records
  a possible delivery before returning content; the store cannot verify what
  the consumer ultimately transmits. Secret sources are never disclosed.
- Retention can archive or erase by time or named condition. Forgetting hides
  records immediately with a 24-hour undo period. Erasure removes managed
  records and index entries, not backups, snapshots or external copies.
  Consumers may provide keyed capture fingerprints to block exact content
  from being automatically re-admitted; this does not detect paraphrases.

Cloud storage, synchronization, storage tiering and agent orchestration are
not part of this local implementation. Swift and Kotlin use the same UniFFI
API; generating bindings is not a substitute for validating native packages
on their target platforms.

## License

[Apache License 2.0](LICENSE).
