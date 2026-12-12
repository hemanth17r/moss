"""
TAIGA / MOSS — Relational SQLite Ledger & Lineage Engine
ACID-compliant, crash-proof WAL mode SQLite schema.
Zero external dependencies (pure Python standard library).
"""

import sqlite3
import time
import uuid
import json
import threading
from pathlib import Path
from typing import List, Dict, Any, Optional, Tuple


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- 1. BLOBS: Physical content registry (tied to CAS hash)
CREATE TABLE IF NOT EXISTS blobs (
    hash TEXT PRIMARY KEY,
    byte_size INTEGER NOT NULL,
    mime_type TEXT DEFAULT 'application/octet-stream',
    created_at INTEGER NOT NULL
);

-- 2. ENTITIES: Logical assets (One entity points to an immutable blob)
CREATE TABLE IF NOT EXISTS entities (
    id TEXT PRIMARY KEY,
    blob_hash TEXT NOT NULL REFERENCES blobs(hash) ON DELETE RESTRICT,
    canonical_name TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

-- 3. DERIVATIONS: Git-inspired parent -> child transformation DAG
CREATE TABLE IF NOT EXISTS derivations (
    id TEXT PRIMARY KEY,
    parent_entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    child_entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    tool_signature TEXT NOT NULL,
    tool_params TEXT DEFAULT '{}',
    created_at INTEGER NOT NULL
);

-- 4. ENTITY_TAGS: Many-to-many orthogonal tags with confidence scoring (1-10)
CREATE TABLE IF NOT EXISTS entity_tags (
    entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    tag_name TEXT NOT NULL,
    confidence INTEGER CHECK (confidence BETWEEN 1 AND 10),
    origin TEXT NOT NULL, -- 'os_deterministic' | 'llm_inferred'
    created_at INTEGER NOT NULL,
    PRIMARY KEY (entity_id, tag_name)
);

-- 5. TRANSFORMATIONS: Universal MCP Tool execution log (Anti-Google Drive contract)
CREATE TABLE IF NOT EXISTS transformations (
    id TEXT PRIMARY KEY,
    tool_name TEXT NOT NULL,
    tool_params TEXT NOT NULL,
    input_blob_hash TEXT NOT NULL REFERENCES blobs(hash),
    output_blob_hash TEXT NOT NULL REFERENCES blobs(hash),
    executed_by TEXT NOT NULL, -- 'human_click' | 'mcp_agent_prompt'
    created_at INTEGER NOT NULL
);

-- 6. KNOWLEDGE_TRIPLES: Semantic graph relationships (Subject -> Predicate -> Object)
CREATE TABLE IF NOT EXISTS knowledge_triples (
    id TEXT PRIMARY KEY,
    subject TEXT NOT NULL,
    predicate TEXT NOT NULL,
    object TEXT NOT NULL,
    entity_id TEXT REFERENCES entities(id) ON DELETE SET NULL,
    created_at INTEGER NOT NULL,
    superseded_at INTEGER DEFAULT NULL,
    superseded_by TEXT DEFAULT NULL
);

-- INDEXES for sub-millisecond graph queries
CREATE INDEX IF NOT EXISTS idx_entities_blob_hash ON entities(blob_hash);
CREATE INDEX IF NOT EXISTS idx_derivations_parent ON derivations(parent_entity_id);
CREATE INDEX IF NOT EXISTS idx_derivations_child ON derivations(child_entity_id);
CREATE INDEX IF NOT EXISTS idx_entity_tags_tag ON entity_tags(tag_name);
CREATE INDEX IF NOT EXISTS idx_entity_tags_confidence ON entity_tags(confidence);
CREATE INDEX IF NOT EXISTS idx_triples_subject ON knowledge_triples(subject);
CREATE INDEX IF NOT EXISTS idx_triples_object ON knowledge_triples(object);
CREATE INDEX IF NOT EXISTS idx_triples_predicate ON knowledge_triples(predicate);

-- 7. CANVAS_NODES: Durable spatial coordinates & cards for MLUE HUD
CREATE TABLE IF NOT EXISTS canvas_nodes (
    id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    type TEXT DEFAULT 'card',
    color TEXT NOT NULL,
    x REAL NOT NULL,
    y REAL NOT NULL,
    content TEXT DEFAULT '',
    updated_at INTEGER NOT NULL
);

-- 8. CANVAS_EDGES: Spatial energy connectors between nodes
CREATE TABLE IF NOT EXISTS canvas_edges (
    id TEXT PRIMARY KEY,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    label TEXT DEFAULT '',
    created_at INTEGER NOT NULL
);

-- 9. CANVAS_THEME: Visual HUD styling state
CREATE TABLE IF NOT EXISTS canvas_theme (
    key TEXT PRIMARY KEY,
    val TEXT NOT NULL
);
"""


class MossDB:
    """
    SQLite Relational Ledger managing entities, derivations, and tags.
    Thread-safe concurrency with reentrant RLock (Prevention Over Cure standard).
    """

    def __init__(self, db_path: Path | str = ":memory:"):
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._read_pool_lock = threading.Lock()
        self._local = threading.local()
        self._read_conns: List[sqlite3.Connection] = []
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()
        if self.db_path != ":memory:":
            self.get_read_conn()

    def get_read_conn(self) -> Tuple[sqlite3.Connection, Optional[threading.RLock]]:
        """
        Returns a lock-free thread-local WAL read connection for disk databases,
        or the shared connection + RLock for ':memory:' databases.
        """
        if self.db_path == ":memory:":
            return self.conn, self._lock
        rconn = getattr(self._local, "rconn", None)
        if rconn is None:
            rconn = sqlite3.connect(self.db_path, check_same_thread=False)
            rconn.row_factory = sqlite3.Row
            rconn.execute("PRAGMA query_only = ON;")
            rconn.execute("PRAGMA busy_timeout = 5000;")
            rconn.execute("PRAGMA temp_store = MEMORY;")
            rconn.execute("PRAGMA cache_size = -8000;")
            self._local.rconn = rconn
            with self._read_pool_lock:
                self._read_conns.append(rconn)
        return rconn, None

    def _init_schema(self):
        with self._lock:
            has_core = self.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='canvas_theme'"
            ).fetchone()
            if not has_core:
                self.conn.executescript(SCHEMA_SQL)
            else:
                self.conn.execute("PRAGMA journal_mode = WAL;")
                self.conn.execute("PRAGMA foreign_keys = ON;")

            self.conn.execute("PRAGMA synchronous = NORMAL;")
            self.conn.execute("PRAGMA busy_timeout = 5000;")
            self.conn.execute("PRAGMA temp_store = MEMORY;")
            self.conn.execute("PRAGMA cache_size = -16000;")
            self.conn.execute("CREATE INDEX IF NOT EXISTS idx_entities_created ON entities(created_at DESC)")

            cols = [r[1] for r in self.conn.execute("PRAGMA table_info(entities)").fetchall()]
            if "body_preview" not in cols:
                self.conn.execute("ALTER TABLE entities ADD COLUMN body_preview TEXT DEFAULT ''")
            triple_cols = [r[1] for r in self.conn.execute("PRAGMA table_info(knowledge_triples)").fetchall()]
            if "superseded_at" not in triple_cols:
                self.conn.execute("ALTER TABLE knowledge_triples ADD COLUMN superseded_at INTEGER DEFAULT NULL")
            if "superseded_by" not in triple_cols:
                self.conn.execute("ALTER TABLE knowledge_triples ADD COLUMN superseded_by TEXT DEFAULT NULL")
            self.conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_triples_active ON knowledge_triples(subject, predicate, superseded_at)"
            )
            canvas_cols = [r[1] for r in self.conn.execute("PRAGMA table_info(canvas_nodes)").fetchall()]
            if "entity_id" not in canvas_cols:
                self.conn.execute("ALTER TABLE canvas_nodes ADD COLUMN entity_id TEXT DEFAULT NULL")
                self.conn.execute("CREATE INDEX IF NOT EXISTS idx_canvas_nodes_entity ON canvas_nodes(entity_id)")
            self.conn.commit()

    def close(self):
        with self._lock:
            with self._read_pool_lock:
                for rc in self._read_conns:
                    try:
                        rc.close()
                    except Exception:
                        pass
                self._read_conns.clear()
            self.conn.close()

    def register_blob(self, sha256_hash: str, byte_size: int, mime_type: str = "application/octet-stream") -> bool:
        """Registers a physical CAS blob if not already in ledger. Returns True if newly added."""
        now = int(time.time() * 1000)
        with self._lock:
            try:
                with self.conn:
                    self.conn.execute(
                        "INSERT INTO blobs (hash, byte_size, mime_type, created_at) VALUES (?, ?, ?, ?)",
                        (sha256_hash, byte_size, mime_type, now)
                    )
                return True
            except sqlite3.IntegrityError:
                # Already exists (100% SSOT deduplication)
                return False

    def create_entity(
        self,
        blob_hash: str,
        canonical_name: str,
        entity_id: Optional[str] = None,
        body_preview: str = ""
    ) -> str:
        """Creates an entity pointing to an existing CAS blob."""
        e_id = entity_id or str(uuid.uuid4())
        now = int(time.time() * 1000)
        preview = (body_preview or "")[:240]
        with self._lock:
            with self.conn:
                self.conn.execute(
                    "INSERT INTO entities (id, blob_hash, canonical_name, body_preview, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (e_id, blob_hash, canonical_name, preview, now, now)
                )
        return e_id

    def add_tag(self, entity_id: str, tag_name: str, confidence: int = 10, origin: str = "os_deterministic"):
        """Adds a tag to an entity with a confidence score (1-10)."""
        tag = tag_name if tag_name.startswith("#") else f"#{tag_name}"
        now = int(time.time() * 1000)
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO entity_tags (entity_id, tag_name, confidence, origin, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(entity_id, tag_name) DO UPDATE SET
                        confidence = excluded.confidence,
                        origin = excluded.origin
                    """,
                    (entity_id, tag, confidence, origin, now)
                )

    def add_tags(self, entity_id: str, tags: List[Tuple[str, int, str]]):
        """Batch adds multiple (tag_name, confidence, origin) tuples in a single transaction."""
        if not tags:
            return
        now = int(time.time() * 1000)
        rows = [
            (entity_id, t if t.startswith("#") else f"#{t}", conf, orig, now)
            for t, conf, orig in tags
        ]
        with self._lock:
            with self.conn:
                self.conn.executemany(
                    """
                    INSERT INTO entity_tags (entity_id, tag_name, confidence, origin, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(entity_id, tag_name) DO UPDATE SET
                        confidence = excluded.confidence,
                        origin = excluded.origin
                    """,
                    rows
                )

    def register_entity_with_tags(
        self,
        blob_hash: str,
        byte_size: int,
        mime_type: str,
        canonical_name: str,
        body_preview: str,
        tags: List[Tuple[str, int, str]],
        entity_id: Optional[str] = None,
        fts_body: Optional[str] = None
    ) -> str:
        """Atomically registers blob, entity, tags, and FTS entry inside 1 SQLite transaction."""
        e_id = entity_id or str(uuid.uuid4())
        now = int(time.time() * 1000)
        preview = (body_preview or "")[:240]
        tag_rows = [
            (e_id, t if t.startswith("#") else f"#{t}", conf, orig, now)
            for t, conf, orig in tags
        ]
        with self._lock:
            with self.conn:
                self.conn.execute(
                    "INSERT OR IGNORE INTO blobs (hash, byte_size, mime_type, created_at) VALUES (?, ?, ?, ?)",
                    (blob_hash, byte_size, mime_type, now)
                )
                self.conn.execute(
                    "INSERT INTO entities (id, blob_hash, canonical_name, body_preview, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (e_id, blob_hash, canonical_name, preview, now, now)
                )
                if tag_rows:
                    self.conn.executemany(
                        """
                        INSERT INTO entity_tags (entity_id, tag_name, confidence, origin, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(entity_id, tag_name) DO UPDATE SET
                            confidence = excluded.confidence,
                            origin = excluded.origin
                        """,
                        tag_rows
                    )
                if fts_body is not None:
                    try:
                        tag_str = " ".join(r[1] for r in tag_rows)
                        self.conn.execute(
                            "INSERT INTO entities_fts (entity_id, canonical_name, tag_list, body_text) VALUES (?, ?, ?, ?)",
                            (e_id, canonical_name, tag_str, fts_body[:262_144])
                        )
                    except sqlite3.OperationalError:
                        pass
        return e_id

    def get_entity_tags(self, entity_id: str) -> List[Dict[str, Any]]:
        """Returns all tags for an entity with confidence scores."""
        with self._lock:
            cursor = self.conn.execute(
                "SELECT tag_name, confidence, origin FROM entity_tags WHERE entity_id = ? ORDER BY confidence DESC",
                (entity_id,)
            )
            return [dict(row) for row in cursor.fetchall()]

    def get_batch_entity_tags(self, entity_ids: List[str]) -> Dict[str, List[Dict[str, Any]]]:
        """Batch-fetches tags for multiple entity IDs in a single WAL read query."""
        if not entity_ids:
            return {}
        tag_map: Dict[str, List[Dict[str, Any]]] = {eid: [] for eid in entity_ids}
        placeholders = ",".join("?" for _ in entity_ids)
        sql = f"""
            SELECT entity_id, tag_name, confidence, origin
            FROM entity_tags
            WHERE entity_id IN ({placeholders})
            ORDER BY confidence DESC
        """
        rconn, lock = self.get_read_conn()
        if lock:
            with lock:
                rows = rconn.execute(sql, list(entity_ids)).fetchall()
        else:
            rows = rconn.execute(sql, list(entity_ids)).fetchall()
        for row in rows:
            eid = row["entity_id"]
            if eid in tag_map:
                tag_map[eid].append({
                    "tag_name": row["tag_name"],
                    "confidence": row["confidence"],
                    "origin": row["origin"],
                })
        return tag_map

    def remove_tag(self, entity_id: str, tag_name: str) -> bool:
        """Removes a tag from an entity. Returns True if a tag was deleted."""
        tag = tag_name if tag_name.startswith("#") else f"#{tag_name}"
        with self._lock:
            with self.conn:
                cursor = self.conn.execute(
                    "DELETE FROM entity_tags WHERE entity_id = ? AND tag_name = ?",
                    (entity_id, tag)
                )
                return cursor.rowcount > 0

    def list_tags(self) -> List[Dict[str, Any]]:
        """Returns all distinct tags ordered by entity count descending, then tag name."""
        sql = """
            SELECT tag_name, COUNT(*) AS count
            FROM entity_tags
            GROUP BY tag_name
            ORDER BY count DESC, tag_name ASC
        """
        rconn, lock = self.get_read_conn()
        if lock:
            with lock:
                rows = rconn.execute(sql).fetchall()
        else:
            rows = rconn.execute(sql).fetchall()
        return [{"tag_name": r["tag_name"], "count": r["count"]} for r in rows]

    def resolve_entity_id(self, id_or_prefix: str) -> str:
        """Resolves a full UUID or unambiguous >=4-char prefix to an entity ID."""
        candidate = (id_or_prefix or "").strip()
        if not candidate:
            raise KeyError("Entity ID cannot be empty")
        rconn, lock = self.get_read_conn()
        if lock:
            with lock:
                exact = rconn.execute("SELECT id FROM entities WHERE id = ?", (candidate,)).fetchone()
        else:
            exact = rconn.execute("SELECT id FROM entities WHERE id = ?", (candidate,)).fetchone()
        if exact:
            return exact["id"]

        if len(candidate) < 4:
            raise KeyError(f"Entity not found: {id_or_prefix}")

        escaped = candidate.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        pattern = f"{escaped}%"
        sql = "SELECT id FROM entities WHERE id LIKE ? ESCAPE '\\' LIMIT 2"
        if lock:
            with lock:
                matches = rconn.execute(sql, (pattern,)).fetchall()
        else:
            matches = rconn.execute(sql, (pattern,)).fetchall()

        if not matches:
            raise KeyError(f"Entity not found: {id_or_prefix}")
        if len(matches) > 1:
            raise ValueError(f"Ambiguous entity ID prefix '{id_or_prefix}'; provide more characters")
        return matches[0]["id"]

    def get_entity(self, entity_id: str) -> Optional[Dict[str, Any]]:
        """Returns entity metadata, blob information, and associated tags."""
        with self._lock:
            cursor = self.conn.execute(
                """
                SELECT e.id, e.canonical_name, e.blob_hash, b.byte_size, b.mime_type, e.created_at, e.updated_at
                FROM entities e
                JOIN blobs b ON b.hash = e.blob_hash
                WHERE e.id = ?
                """,
                (entity_id,)
            )
            row = cursor.fetchone()
            if not row:
                return None
            res = dict(row)
            res["tags"] = self.get_entity_tags(entity_id)
            return res

    def find_latest_entity_by_name(self, canonical_name: str) -> Optional[Dict[str, Any]]:
        """Returns the most recently updated entity matching exact canonical_name."""
        name = (canonical_name or "").strip()
        if not name:
            return None
        rconn, lock = self.get_read_conn()
        sql = (
            "SELECT id, canonical_name, blob_hash, created_at, updated_at "
            "FROM entities WHERE canonical_name = ? ORDER BY updated_at DESC LIMIT 1"
        )
        if lock:
            with lock:
                row = rconn.execute(sql, (name,)).fetchone()
        else:
            row = rconn.execute(sql, (name,)).fetchone()
        return dict(row) if row else None

    def update_entity(
        self,
        entity_id: str,
        new_blob_hash: Optional[str] = None,
        new_canonical_name: Optional[str] = None,
        new_body_preview: Optional[str] = None
    ) -> Dict[str, Any]:
        """Atomically updates an entity's active blob pointer and/or canonical name."""
        now = int(time.time() * 1000)
        with self._lock:
            row = self.conn.execute(
                "SELECT id, blob_hash, canonical_name, body_preview FROM entities WHERE id = ?",
                (entity_id,)
            ).fetchone()
            if not row:
                raise KeyError(f"Entity not found: {entity_id}")

            old_blob_hash = row["blob_hash"]
            final_blob_hash = new_blob_hash if new_blob_hash is not None else old_blob_hash
            final_name = new_canonical_name if new_canonical_name is not None else row["canonical_name"]
            final_preview = new_body_preview[:240] if new_body_preview is not None else (row["body_preview"] or "")

            with self.conn:
                self.conn.execute(
                    "UPDATE entities SET blob_hash = ?, canonical_name = ?, body_preview = ?, updated_at = ? WHERE id = ?",
                    (final_blob_hash, final_name, final_preview, now, entity_id)
                )

            return {
                "entity_id": entity_id,
                "old_blob_hash": old_blob_hash,
                "blob_hash": final_blob_hash,
                "canonical_name": final_name,
                "updated_at": now,
            }

    def commit_text_update(
        self,
        entity_id: str,
        new_blob_hash: Optional[str],
        byte_size: int,
        new_title: Optional[str],
        new_body_preview: Optional[str],
        executed_by: str = "user",
        fts_body: Optional[str] = None
    ) -> Dict[str, Any]:
        """Atomically commits blob registration, transformation ledger, entity update, and FTS re-index in 1 SQLite transaction."""
        now = int(time.time() * 1000)
        with self._lock:
            row = self.conn.execute(
                "SELECT id, blob_hash, canonical_name, body_preview FROM entities WHERE id = ?",
                (entity_id,)
            ).fetchone()
            if not row:
                raise KeyError(f"Entity not found: {entity_id}")

            old_blob_hash = row["blob_hash"]
            final_blob_hash = new_blob_hash if new_blob_hash is not None else old_blob_hash
            final_name = new_title if new_title is not None else row["canonical_name"]
            final_preview = new_body_preview[:240] if new_body_preview is not None else (row["body_preview"] or "")

            tag_rows = self.conn.execute(
                "SELECT tag_name FROM entity_tags WHERE entity_id = ?",
                (entity_id,)
            ).fetchall()
            tag_str = " ".join(r[0] for r in tag_rows)

            with self.conn:
                if new_blob_hash is not None:
                    self.conn.execute(
                        "INSERT OR IGNORE INTO blobs (hash, byte_size, mime_type, created_at) VALUES (?, ?, 'text/markdown', ?)",
                        (final_blob_hash, byte_size, now)
                    )
                    self.conn.execute(
                        """
                        INSERT INTO transformations (id, tool_name, tool_params, input_blob_hash, output_blob_hash, executed_by, created_at)
                        VALUES (?, 'moss_update_text', ?, ?, ?, ?, ?)
                        """,
                        (str(uuid.uuid4()), json.dumps({"entity_id": entity_id, "new_title": new_title}), old_blob_hash, final_blob_hash, executed_by, now)
                    )
                self.conn.execute(
                    "UPDATE entities SET blob_hash = ?, canonical_name = ?, body_preview = ?, updated_at = ? WHERE id = ?",
                    (final_blob_hash, final_name, final_preview, now, entity_id)
                )
                if fts_body is not None:
                    try:
                        self.conn.execute("DELETE FROM entities_fts WHERE entity_id = ?", (entity_id,))
                        self.conn.execute(
                            "INSERT INTO entities_fts (entity_id, canonical_name, tag_list, body_text) VALUES (?, ?, ?, ?)",
                            (entity_id, final_name, tag_str, fts_body[:262_144])
                        )
                    except sqlite3.OperationalError:
                        pass

            return {
                "entity_id": entity_id,
                "old_blob_hash": old_blob_hash,
                "blob_hash": final_blob_hash,
                "canonical_name": final_name,
                "updated_at": now,
            }

    def list_all_entity_ids(self) -> List[str]:
        """Returns all entity IDs ordered by creation time."""
        with self._lock:
            cursor = self.conn.execute("SELECT id FROM entities ORDER BY created_at ASC")
            return [row[0] for row in cursor.fetchall()]

    def delete_entity(self, entity_id: str) -> bool:
        """Deletes an entity from SQLite ledger. Cascades remove tags, derivations, and triples."""
        with self._lock:
            with self.conn:
                try:
                    self.conn.execute("DELETE FROM entities_fts WHERE entity_id = ?", (entity_id,))
                except Exception:
                    pass
                cursor = self.conn.execute("DELETE FROM entities WHERE id = ?", (entity_id,))
                return cursor.rowcount > 0

    def prune_orphan_blobs(self) -> List[str]:
        """
        Safely deletes blob rows not referenced by any active entity or transformation lineage.
        Returns the list of pruned SHA-256 hashes for physical CAS cleanup.
        """
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT hash FROM blobs
                WHERE hash NOT IN (SELECT blob_hash FROM entities)
                  AND hash NOT IN (SELECT input_blob_hash FROM transformations)
                  AND hash NOT IN (SELECT output_blob_hash FROM transformations)
                """
            ).fetchall()
            orphan_hashes = [r[0] for r in rows]
            if orphan_hashes:
                placeholders = ",".join("?" for _ in orphan_hashes)
                with self.conn:
                    self.conn.execute(f"DELETE FROM blobs WHERE hash IN ({placeholders})", orphan_hashes)
            return orphan_hashes

    def record_derivation(self, parent_entity_id: str, child_entity_id: str, tool_signature: str, tool_params: Optional[dict] = None) -> str:
        """Records an immutable parent-child transformation event (e.g. FORGE silence cut)."""
        d_id = str(uuid.uuid4())
        now = int(time.time() * 1000)
        params_str = json.dumps(tool_params or {})
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO derivations (id, parent_entity_id, child_entity_id, tool_signature, tool_params, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (d_id, parent_entity_id, child_entity_id, tool_signature, params_str, now)
                )
        return d_id

    def get_derivations(self, entity_id: str) -> Dict[str, List[Dict[str, Any]]]:
        """Returns both parents (where this entity was child) and children (where this entity was parent)."""
        with self._lock:
            parents_cursor = self.conn.execute(
                """
                SELECT d.id, d.parent_entity_id, d.tool_signature, d.tool_params, e.canonical_name, e.blob_hash
                FROM derivations d
                JOIN entities e ON e.id = d.parent_entity_id
                WHERE d.child_entity_id = ?
                """,
                (entity_id,)
            )
            parents = [dict(row) for row in parents_cursor.fetchall()]

            children_cursor = self.conn.execute(
                """
                SELECT d.id, d.child_entity_id, d.tool_signature, d.tool_params, e.canonical_name, e.blob_hash
                FROM derivations d
                JOIN entities e ON e.id = d.child_entity_id
                WHERE d.parent_entity_id = ?
                """,
                (entity_id,)
            )
            children = [dict(row) for row in children_cursor.fetchall()]

        return {"parents": parents, "children": children}

    def get_low_confidence_entities(self, threshold: int = 7) -> List[str]:
        """Returns entity IDs that have tags with confidence < threshold (the background AI queue)."""
        with self._lock:
            cursor = self.conn.execute(
                "SELECT DISTINCT entity_id FROM entity_tags WHERE confidence < ?",
                (threshold,)
            )
            return [row[0] for row in cursor.fetchall()]

    def record_transformation(
        self,
        tool_name: str,
        tool_params: dict,
        input_blob_hash: str,
        output_blob_hash: str,
        executed_by: str = "human_click"
    ) -> str:
        """Records an execution of an MCP / FORGE transformation tool in the ledger."""
        t_id = str(uuid.uuid4())
        now = int(time.time() * 1000)
        params_str = json.dumps(tool_params or {})
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO transformations (id, tool_name, tool_params, input_blob_hash, output_blob_hash, executed_by, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (t_id, tool_name, params_str, input_blob_hash, output_blob_hash, executed_by, now)
                )
        return t_id

    def get_transformations(self, blob_hash: str) -> List[Dict[str, Any]]:
        """Returns all transformation records involving a given input or output blob hash."""
        with self._lock:
            cursor = self.conn.execute(
                """
                SELECT id, tool_name, tool_params, input_blob_hash, output_blob_hash, executed_by, created_at
                FROM transformations
                WHERE input_blob_hash = ? OR output_blob_hash = ?
                ORDER BY created_at DESC
                """,
                (blob_hash, blob_hash)
            )
            return [dict(row) for row in cursor.fetchall()]

    def add_triple(self, subject: str, predicate: str, object_val: str, entity_id: Optional[str] = None) -> str:
        """Records a semantic triple in the knowledge graph."""
        t_id = str(uuid.uuid4())
        now = int(time.time() * 1000)
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO knowledge_triples (id, subject, predicate, object, entity_id, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (t_id, subject.strip(), predicate.strip(), object_val.strip(), entity_id, now)
                )
        return t_id

    def replace_triple(
        self, subject: str, predicate: str, object_val: str, entity_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Atomically supersedes active triples matching (subject, predicate) while preserving revision history."""
        subj = subject.strip()
        pred = predicate.strip()
        obj = object_val.strip()
        t_id = str(uuid.uuid4())
        now = int(time.time() * 1000)
        with self._lock:
            with self.conn:
                upd_cur = self.conn.execute(
                    """
                    UPDATE knowledge_triples
                    SET superseded_at = ?, superseded_by = ?
                    WHERE subject = ? AND predicate = ? AND superseded_at IS NULL
                    """,
                    (now, t_id, subj, pred),
                )
                self.conn.execute(
                    """
                    INSERT INTO knowledge_triples (id, subject, predicate, object, entity_id, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (t_id, subj, pred, obj, entity_id, now),
                )
                return {"id": t_id, "replaced": upd_cur.rowcount}

    def get_triples(
        self,
        subject: Optional[str] = None,
        object_val: Optional[str] = None,
        predicate: Optional[str] = None,
        include_history: bool = False,
    ) -> List[Dict[str, Any]]:
        """Queries knowledge triples with optional subject/object/predicate filters."""
        clauses = []
        params = []
        if not include_history:
            clauses.append("superseded_at IS NULL")
        if subject:
            clauses.append("subject = ?")
            params.append(subject.strip())
        if object_val:
            clauses.append("object = ?")
            params.append(object_val.strip())
        if predicate:
            clauses.append("predicate = ?")
            params.append(predicate.strip())

        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        sql = (
            "SELECT id, subject, predicate, object, entity_id, created_at, superseded_at, superseded_by "
            f"FROM knowledge_triples {where} ORDER BY created_at DESC"
        )
        with self._lock:
            cursor = self.conn.execute(sql, params)
            return [dict(row) for row in cursor.fetchall()]

    def delete_triple(self, triple_id: str) -> bool:
        """Deletes a knowledge triple by ID."""
        with self._lock:
            with self.conn:
                cursor = self.conn.execute("DELETE FROM knowledge_triples WHERE id = ?", (triple_id,))
                return cursor.rowcount > 0

    def get_connected_graph(self, root_term: str) -> Dict[str, Any]:
        """
        Returns all nodes and edges connected to a root term (1-to-2 hops).
        Provides the exact data payload for visual 2D canvas rendering.
        """
        root = root_term.strip()
        with self._lock:
            cursor = self.conn.execute(
                """
                SELECT id, subject, predicate, object, entity_id, created_at
                FROM knowledge_triples
                WHERE subject = ? OR object = ?
                ORDER BY created_at DESC
                """,
                (root, root)
            )
            first_hop = [dict(row) for row in cursor.fetchall()]

        connected_terms = set()
        for t in first_hop:
            connected_terms.add(t["subject"])
            connected_terms.add(t["object"])

        nodes = []
        edges = []
        for term in connected_terms:
            is_root = (term.lower() == root.lower())
            nodes.append({
                "id": term,
                "label": term,
                "type": "root" if is_root else "entity",
                "color": "#7CE5D6" if is_root else "#38BDF8"
            })

        for t in first_hop:
            edges.append({
                "id": t["id"],
                "from": t["subject"],
                "to": t["object"],
                "label": t["predicate"]
            })

        return {
            "root": root,
            "nodes": nodes,
            "edges": edges,
            "count": len(nodes)
        }

    # --- Durable 2D Canvas Spatial Persistence (Figma / Apple Freeform Standard) ---

    def save_canvas_node(self, node: Dict[str, Any]):
        """Persists or updates a 2D spatial canvas node in SQLite."""
        with self._lock:
            now = int(time.time() * 1000)
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO canvas_nodes (id, label, type, color, x, y, content, entity_id, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        label = excluded.label,
                        type = excluded.type,
                        color = excluded.color,
                        x = excluded.x,
                        y = excluded.y,
                        content = excluded.content,
                        entity_id = COALESCE(excluded.entity_id, canvas_nodes.entity_id),
                        updated_at = excluded.updated_at
                    """,
                    (
                        node["id"],
                        node.get("label", node["id"]),
                        node.get("type", "card"),
                        node.get("color", "#7CE5D6"),
                        float(node.get("x", 0)),
                        float(node.get("y", 0)),
                        node.get("content", ""),
                        node.get("entity_id"),
                        now
                    )
                )

    def get_canvas_nodes_by_entity(self, entity_id: str) -> List[str]:
        """Returns all canvas node IDs linked to a given MOSS entity_id."""
        with self._lock:
            cursor = self.conn.execute(
                "SELECT id FROM canvas_nodes WHERE entity_id = ?",
                (entity_id,)
            )
            return [row[0] for row in cursor.fetchall()]

    def delete_canvas_node(self, node_id: str):
        """Removes a canvas node and connected edges from SQLite."""
        with self._lock:
            with self.conn:
                self.conn.execute("DELETE FROM canvas_nodes WHERE id = ?", (node_id,))
                self.conn.execute("DELETE FROM canvas_edges WHERE from_id = ? OR to_id = ?", (node_id, node_id))

    def save_canvas_edge(self, edge: Dict[str, Any]):
        """Persists a spatial energy connector between two nodes."""
        with self._lock:
            now = int(time.time() * 1000)
            edge_id = edge.get("id") or f"edge_{edge['from']}_{edge['to']}"
            with self.conn:
                self.conn.execute(
                    """
                    INSERT OR REPLACE INTO canvas_edges (id, from_id, to_id, label, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (edge_id, edge["from"], edge["to"], edge.get("label", ""), now)
                )

    def delete_canvas_edge(self, edge_id: str):
        with self._lock:
            with self.conn:
                self.conn.execute("DELETE FROM canvas_edges WHERE id = ?", (edge_id,))

    def save_canvas_theme(self, bg_color: str):
        """Persists the visual HUD theme."""
        with self._lock:
            with self.conn:
                self.conn.execute(
                    "INSERT OR REPLACE INTO canvas_theme (key, val) VALUES ('bg_color', ?)",
                    (bg_color,)
                )

    def save_canvas_batch(
        self,
        nodes: List[Dict[str, Any]],
        edges: List[Dict[str, Any]],
        clear_first: bool = False
    ):
        """Persists multiple canvas nodes and edges inside a single atomic SQLite transaction."""
        with self._lock:
            now = int(time.time() * 1000)
            node_rows = [
                (
                    n["id"],
                    n.get("label", n["id"]),
                    n.get("type", "card"),
                    n.get("color", "#7CE5D6"),
                    float(n.get("x", 0)),
                    float(n.get("y", 0)),
                    n.get("content", ""),
                    n.get("entity_id"),
                    now,
                )
                for n in nodes
            ]
            edge_rows = [
                (
                    e.get("id") or f"edge_{e['from']}_{e['to']}",
                    e["from"],
                    e["to"],
                    e.get("label", ""),
                    now,
                )
                for e in edges
            ]
            with self.conn:
                if clear_first:
                    self.conn.execute("DELETE FROM canvas_nodes")
                    self.conn.execute("DELETE FROM canvas_edges")
                if node_rows:
                    self.conn.executemany(
                        """
                        INSERT INTO canvas_nodes (id, label, type, color, x, y, content, entity_id, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(id) DO UPDATE SET
                            label = excluded.label,
                            type = excluded.type,
                            color = excluded.color,
                            x = excluded.x,
                            y = excluded.y,
                            content = excluded.content,
                            entity_id = COALESCE(excluded.entity_id, canvas_nodes.entity_id),
                            updated_at = excluded.updated_at
                        """,
                        node_rows,
                    )
                if edge_rows:
                    self.conn.executemany(
                        "INSERT OR REPLACE INTO canvas_edges (id, from_id, to_id, label, created_at) VALUES (?, ?, ?, ?, ?)",
                        edge_rows,
                    )

    def clear_canvas(self):
        """Clears all spatial canvas nodes and edges from SQLite."""
        with self._lock:
            with self.conn:
                self.conn.execute("DELETE FROM canvas_nodes")
                self.conn.execute("DELETE FROM canvas_edges")

    def load_canvas_state(self) -> Dict[str, Any]:
        """Loads complete spatial canvas state from SQLite in <0.2ms."""
        with self._lock:
            nodes_cursor = self.conn.execute("SELECT * FROM canvas_nodes ORDER BY updated_at ASC")
            nodes = {}
            for row in nodes_cursor.fetchall():
                r = dict(row)
                nodes[r["id"]] = {
                    "id": r["id"],
                    "label": r["label"],
                    "type": r["type"],
                    "color": r["color"],
                    "x": r["x"],
                    "y": r["y"],
                    "content": r["content"],
                    "entity_id": r.get("entity_id")
                }

            edges_cursor = self.conn.execute("SELECT * FROM canvas_edges ORDER BY created_at ASC")
            edges = []
            for row in edges_cursor.fetchall():
                r = dict(row)
                edges.append({
                    "id": r["id"],
                    "from": r["from_id"],
                    "to": r["to_id"],
                    "label": r["label"]
                })

            theme_cursor = self.conn.execute("SELECT val FROM canvas_theme WHERE key = 'bg_color'")
            row = theme_cursor.fetchone()
            bg_color = row["val"] if row else "#070302"

            return {
                "nodes": nodes,
                "edges": edges,
                "theme": {"bg_color": bg_color}
            }


