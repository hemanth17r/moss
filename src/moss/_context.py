"""
MOSS CLI — Shared Runtime Context, Storage Resolution, and Output Formatting.
"""

import json
import os
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator, Optional


class CliError(Exception):
    """Domain or runtime error surfaced cleanly by the CLI."""

    def __init__(self, message: str, exit_code: int = 1):
        super().__init__(message)
        self.message = message
        self.exit_code = exit_code


@dataclass(frozen=True)
class CliContext:
    """Global options passed to every MOSS command handler."""

    root: Optional[str] = None
    as_json: bool = False


def resolve_storage_root(root_override: Optional[str] = None) -> Path:
    """Resolves the active MOSS root directory from --root, MOSS_HOME, TAIGA_HOME, or ~/.moss."""
    raw = root_override or os.environ.get("MOSS_HOME") or os.environ.get("TAIGA_HOME")
    root = Path(raw).expanduser().resolve() if raw else (Path.home() / ".moss").resolve()
    root.mkdir(parents=True, exist_ok=True)
    return root


@contextmanager
def open_moss(root_override: Optional[str] = None) -> Iterator[tuple]:
    """
    Opens (CASEngine, MossDB, IngestionEngine, QueryEngine) and guarantees
    the SQLite WAL connection closes cleanly on exit.
    """
    from .cas import CASEngine
    from .db import MossDB
    from .ingest import IngestionEngine
    from .query import QueryEngine

    root = resolve_storage_root(root_override)
    cas = CASEngine(root)
    db = MossDB(root / "moss.db")
    try:
        ingestion = IngestionEngine(cas, db)
        query = QueryEngine(db, cas=cas)
        yield cas, db, ingestion, query
    finally:
        db.close()


def emit(data: Any, human_text: str, as_json: bool) -> int:
    """Writes deterministic JSON or concise human text to stdout."""
    if as_json:
        sys.stdout.write(json.dumps(data, indent=2) + "\n")
    else:
        if human_text:
            sys.stdout.write(human_text.rstrip("\n") + "\n")
    sys.stdout.flush()
    return 0


def emit_error(message: str, as_json: bool, exit_code: int = 1) -> int:
    """Writes structured JSON error or stderr message and returns exit code."""
    if as_json:
        sys.stderr.write(json.dumps({"error": message}) + "\n")
    else:
        sys.stderr.write(f"Error: {message}\n")
    sys.stderr.flush()
    return exit_code
