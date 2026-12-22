import gc
import importlib
import os
import shutil
import sys
import tempfile
from pathlib import Path
from subprocess import run


ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "target" / "debug"
GENERATED = ROOT / "target" / "python"


def library_filename() -> str:
    if sys.platform == "darwin":
        return "liblorespan.dylib"
    if sys.platform.startswith("win"):
        return "lorespan.dll"
    return "liblorespan.so"


def main() -> None:
    library = TARGET / library_filename()
    run(["cargo", "build", "--lib"], cwd=ROOT, check=True)
    run(
        [
            "cargo",
            "run",
            "--features",
            "bindgen",
            "--bin",
            "uniffi-bindgen",
            "--",
            "generate",
            "--library",
            str(library),
            "--language",
            "python",
            "--out-dir",
            str(GENERATED),
        ],
        cwd=ROOT,
        check=True,
    )
    shutil.copy2(library, GENERATED / library_filename())
    sys.path.insert(0, str(GENERATED))
    lorespan = importlib.import_module("lorespan")

    with tempfile.TemporaryDirectory() as directory:
        database = os.path.join(directory, "memory.sqlite")
        store = lorespan.MemoryStore.open(database)
        source_id = store.record_source(
            "I met Sam at a robotics conference last week.",
            "chat",
            None,
            None,
        )
        sam_id = store.record_entity("person", "Sam")
        meeting_id = store.record_entity("event", "Robotics conference")
        store.assert_statement(
            lorespan.StatementInput(
                subject_id=meeting_id,
                property="participant",
                value_text=None,
                value_entity_id=sam_id,
                source_id=source_id,
                confidence=1.0,
                valid_from_ms=None,
            )
        )

        del store
        gc.collect()

        reopened = lorespan.MemoryStore.open(database)
        results = reopened.recall("conference", 10)
        assert any(
            result.source_id == source_id and "Sam" in result.related_entities
            for result in results
        ), results
        del reopened
        gc.collect()

    print("Python-to-Rust SQLite persistence and recall passed.")


if __name__ == "__main__":
    main()
