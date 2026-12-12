# MOSS

**Local-first SQLite WAL + SHA-256 Content-Addressable Storage + knowledge-triple memory for AI agents and humans.**  
Zero external dependencies. Pure Python 3.10+ standard library.

```text
~/.moss/ (or --root / MOSS_HOME)
├── moss.db          # SQLite WAL + FTS5 trigram search + knowledge_triples
└── cas/ab/cd/...    # Deduplicated SHA-256 content-addressable blobs
```

## Why MOSS

AI agents lose context across sessions, duplicate files across directories, and don't need a cloud vector database just to remember deterministic facts and notes.

- **Zero dependencies:** Runs anywhere Python 3.10+ runs (`sqlite3`, `hashlib`, `pathlib`).
- **SHA-256 CAS deduplication:** Store notes and files once; update notes with full lineage tracking (`derivation_lineage`).
- **Structured `knowledge_triples`:** Store `(subject, predicate, object)` facts with `--replace` superseding and instant `profile` lookups.
- **Multi-tag intersection + FTS5 trigram search:** Combine `#tag` filters with fast substring/full-text queries.
- **Agent-native `--json` mode:** Deterministic JSON output on every command for shell tools and MCP/CLI agents.

## Install

```bash
git clone https://github.com/hemanth17r/moss.git
cd moss
pip install -e .
```

## 30-Second Quickstart

```bash
# 1. Save a note or ingest a file
moss note "SQLite WAL + SHA-256 CAS" --title Arch.md --tag design
moss add ./diagram.png --tag architecture

# 2. Attach structured facts & query by subject
moss fact set MOSS storage "SQLite WAL" --replace
moss profile MOSS --full

# 3. Search by text + multi-tag intersection (or JSON for agents)
moss find "WAL" --tag design --json
```

## Commands

| Command | Purpose |
| :--- | :--- |
| `moss note "<text>" --title <name> --tag <t>` | Save/upsert a text note in CAS (`--upsert` updates in-place with history) |
| `moss add <file> --tag <t>` | Ingest any file into SHA-256 CAS |
| `moss find <query> --tag <t>` | FTS5 + multi-tag AND intersection search |
| `moss read <id_or_prefix>` | Read note text or file metadata |
| `moss export <id_or_name> <dest>` | Export a CAS blob back to disk |
| `moss fact set/list/rm` | Manage `(subject, predicate, object)` knowledge triples |
| `moss profile <subject> [--full]` | Instant progressive-disclosure lookup of facts + linked docs |
| `moss tags` / `moss vacuum` | List tag counts or prune unreferenced CAS blobs |

## Footprint & Measured Local Latency

Measured in-process on Python 3.13 (Windows 11, SQLite WAL + FTS5 trigram):

| Metric | Measured |
| :--- | :--- |
| Core engine (`src/moss/`) | `~74 KB` (`5` stdlib files, `0` external deps) |
| `moss find` (FTS5 + tag AND) | `~6.3 ms` |
| `moss profile` (facts + docs) | `~6.8 ms` |
| `moss fact set` | `~17.9 ms` |

## Tests

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```

---

Extracted from the **TAIGA** ecosystem by [Hemanth Reddy](https://ahr21.pages.dev/) (`LEGION`). MIT License.
