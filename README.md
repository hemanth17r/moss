# MOSS

**Local-first SQLite WAL + SHA-256 Content-Addressable Storage + knowledge-triple memory for AI agents.**  
Zero external dependencies · Pure Python 3.10+ stdlib.

- **Portfolio & Ecosystem (SSOT):** [ahr21.pages.dev](https://ahr21.pages.dev/)

## Install via Agent

Copy and paste this prompt into your coding agent:

```text
Install MOSS from https://github.com/hemanth17r/moss on this machine using Python 3.10+, verify the `moss` CLI runs, and confirm storage initializes cleanly.
```

## Storage Layout (`~/.moss/` or `MOSS_HOME`)

```text
~/.moss/
├── moss.db          # SQLite WAL + FTS5 trigram index + knowledge_triples
└── cas/ab/cd/...    # Deduplicated SHA-256 content-addressable blobs
```

## Agent Interface (`--json` on every command)

| Command | Purpose |
| :--- | :--- |
| `moss note "<text>" --title <name> --tag <t> [--upsert]` | Store or update a deduplicated Markdown/text note |
| `moss add <file> --tag <t>` | Ingest a binary/media file into SHA-256 CAS |
| `moss find <query> --tag <t> --json` | FTS5 trigram + multi-tag AND search |
| `moss read <id_or_prefix>` | Read stored note text or file metadata |
| `moss export <id_or_name> <dest>` | Export a CAS blob back to disk |
| `moss fact set/list/rm` | Manage `(subject, predicate, object)` triples with `--replace` |
| `moss profile <subject> [--full] --json` | Progressive-disclosure lookup of facts + linked docs |
| `moss tags` / `moss vacuum` | List tag counts or prune unreferenced blobs |

MIT License · [ahr21.pages.dev](https://ahr21.pages.dev/)
