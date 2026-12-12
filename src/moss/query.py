"""
TAIGA / MOSS — Lineage Walks & FTS5 Trigram Query Engine
Enables sub-5ms multi-tag intersection, full body-text FTS5 search,
batch tag hydration (zero N+1 queries), and recursive lineage graph walks.
Zero external dependencies (pure Python standard library).
"""

from typing import List, Dict, Any, Optional
from .db import MossDB


TEXT_EXTENSIONS = {".md", ".txt", ".json", ".py", ".ts", ".js", ".csv", ".log", ".yaml", ".yml"}
MAX_FTS_BODY_BYTES = 262_144  # 256 KB safety cap for full-text body indexing


class QueryEngine:
    """
    Query Engine for MOSS.
    Provides:
      - Multi-tag intersection filtering.
      - FTS5 full-text / trigram searching across title, tags, AND note body text.
      - Short-query (<3 chars) safe LIKE fallback + FTS5 operator escaping.
      - Complete Git-style ancestral derivation graph walks.
    """

    def __init__(self, db: MossDB, cas=None):
        self.db = db
        self.cas = cas
        self._init_fts()

    def _init_fts(self):
        """Initializes or upgrades the FTS5 virtual table to index body_text."""
        with self.db._lock:
            cols_cursor = self.db.conn.execute("PRAGMA table_info(entities_fts)")
            existing_cols = [row[1] for row in cols_cursor.fetchall()]

            if existing_cols and "body_text" in existing_cols:
                return  # Already initialized on boot (zero fsync overhead)

            needs_backfill = False
            if existing_cols and "body_text" not in existing_cols:
                self.db.conn.execute("DROP TABLE IF EXISTS entities_fts")
                needs_backfill = True

            self.db.conn.executescript(
                """
                CREATE VIRTUAL TABLE IF NOT EXISTS entities_fts USING fts5(
                    entity_id UNINDEXED,
                    canonical_name,
                    tag_list,
                    body_text,
                    tokenize = 'trigram'
                );
                """
            )
            self.db.conn.commit()

        if needs_backfill:
            for eid in self.db.list_all_entity_ids():
                self.index_entity(eid)

    def _resolve_body_text(self, blob_hash: str, canonical_name: str, mime_type: str, byte_size: int) -> str:
        """Reads UTF-8 note body from CAS if the entity is a compact text asset."""
        if not self.cas or byte_size > MAX_FTS_BODY_BYTES:
            return ""
        is_text_mime = mime_type.startswith("text/") or mime_type == "application/json"
        name_lower = canonical_name.lower()
        is_text_ext = any(name_lower.endswith(ext) for ext in TEXT_EXTENSIONS)
        if not (is_text_mime or is_text_ext):
            return ""

        blob_path = self.cas.get_path(blob_hash)
        if not blob_path or not blob_path.is_file():
            return ""
        try:
            return blob_path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            return ""

    def index_entity(
        self,
        entity_id: str,
        body_text: Optional[str] = None,
        canonical_name: Optional[str] = None,
        tag_names: Optional[List[str]] = None
    ):
        """Updates FTS5 index for a single entity, its tags, and its text body."""
        if canonical_name is not None and tag_names is not None and body_text is not None:
            tag_str = " ".join(tag_names)
            resolved_body = body_text[:MAX_FTS_BODY_BYTES]
            with self.db._lock:
                with self.db.conn:
                    self.db.conn.execute("DELETE FROM entities_fts WHERE entity_id = ?", (entity_id,))
                    self.db.conn.execute(
                        "INSERT INTO entities_fts (entity_id, canonical_name, tag_list, body_text) VALUES (?, ?, ?, ?)",
                        (entity_id, canonical_name, tag_str, resolved_body)
                    )
            return

        with self.db._lock:
            cursor = self.db.conn.execute(
                """
                SELECT e.canonical_name, e.blob_hash, b.mime_type, b.byte_size
                FROM entities e
                JOIN blobs b ON b.hash = e.blob_hash
                WHERE e.id = ?
                """,
                (entity_id,)
            )
            row = cursor.fetchone()
            if not row:
                return

            name = row["canonical_name"]
            tags = self.db.get_entity_tags(entity_id)
            tag_str = " ".join(t["tag_name"] for t in tags)

            if body_text is not None:
                resolved_body = body_text[:MAX_FTS_BODY_BYTES]
            else:
                resolved_body = self._resolve_body_text(
                    row["blob_hash"], name, row["mime_type"], row["byte_size"]
                )

            with self.db.conn:
                self.db.conn.execute("DELETE FROM entities_fts WHERE entity_id = ?", (entity_id,))
                self.db.conn.execute(
                    "INSERT INTO entities_fts (entity_id, canonical_name, tag_list, body_text) VALUES (?, ?, ?, ?)",
                    (entity_id, name, tag_str, resolved_body)
                )

    @staticmethod
    def _escape_fts_query(raw_query: str) -> str:
        """
        Converts raw user search strings into safe multi-token FTS5 expressions.
        Each whitespace-delimited token is phrase-quoted to neutralize FTS5 operators (+, -, :, *).
        """
        tokens = [t.strip() for t in raw_query.split() if t.strip()]
        if not tokens:
            return '""'
        return " ".join('"' + t.replace('"', '""') + '"' for t in tokens)

    def _hydrate_tags_batch(self, results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Hydrates entity tags in 1 batched query instead of N+1 loops."""
        if not results:
            return results
        tag_map = self.db.get_batch_entity_tags([r["id"] for r in results])
        for res in results:
            res["tags"] = tag_map.get(res["id"], [])
        return results

    def search_text(self, query_str: str) -> List[Dict[str, Any]]:
        """
        Executes sub-5ms full-text search across entity titles, tags, AND note bodies.
        """
        clean = (query_str or "").strip()
        if not clean:
            return []

        tokens = [t.strip() for t in clean.split() if t.strip()]
        use_fts = bool(tokens) and all(len(t) >= 3 for t in tokens)

        if use_fts:
            sql = """
            SELECT e.id, e.canonical_name, e.blob_hash, b.byte_size, b.mime_type, e.created_at,
                   SUBSTR(fts.body_text, 1, 240) AS text_preview
            FROM entities_fts fts
            JOIN entities e ON e.id = fts.entity_id
            JOIN blobs b ON b.hash = e.blob_hash
            WHERE entities_fts MATCH ?
            LIMIT 50
            """
            param: tuple = (self._escape_fts_query(clean),)
        else:
            token_clauses = []
            params_list: List[str] = []
            for tok in tokens:
                like_pat = f"%{tok}%"
                token_clauses.append("(fts.canonical_name LIKE ? OR fts.tag_list LIKE ? OR fts.body_text LIKE ?)")
                params_list.extend([like_pat, like_pat, like_pat])
            where_like = " AND ".join(token_clauses)
            sql = f"""
            SELECT e.id, e.canonical_name, e.blob_hash, b.byte_size, b.mime_type, e.created_at,
                   SUBSTR(fts.body_text, 1, 240) AS text_preview
            FROM entities_fts fts
            JOIN entities e ON e.id = fts.entity_id
            JOIN blobs b ON b.hash = e.blob_hash
            WHERE {where_like}
            LIMIT 50
            """
            param = tuple(params_list)

        rconn, lock = self.db.get_read_conn()
        if lock:
            with lock:
                results = [dict(row) for row in rconn.execute(sql, param).fetchall()]
        else:
            results = [dict(row) for row in rconn.execute(sql, param).fetchall()]

        return self._hydrate_tags_batch(results)

    def query_by_tags(self, tags: List[str], min_confidence: int = 1) -> List[Dict[str, Any]]:
        """
        Finds entities that match ALL provided tags with confidence >= min_confidence.
        Multi-tag intersection without creating duplicate files.
        """
        if not tags:
            return []

        formatted_tags = [t if t.startswith("#") else f"#{t}" for t in tags]
        n_tags = len(formatted_tags)
        placeholders = ",".join("?" for _ in formatted_tags)

        sql = f"""
        SELECT e.id, e.canonical_name, e.blob_hash, b.byte_size, b.mime_type, e.created_at,
               COALESCE(e.body_preview, '') AS text_preview
        FROM entities e
        JOIN blobs b ON b.hash = e.blob_hash
        JOIN entity_tags t ON t.entity_id = e.id
        WHERE t.tag_name IN ({placeholders}) AND t.confidence >= ?
        GROUP BY e.id
        HAVING COUNT(DISTINCT t.tag_name) = ?
        ORDER BY e.created_at DESC
        """

        params = [*formatted_tags, min_confidence, n_tags]
        rconn, lock = self.db.get_read_conn()
        if lock:
            with lock:
                results = [dict(row) for row in rconn.execute(sql, params).fetchall()]
        else:
            results = [dict(row) for row in rconn.execute(sql, params).fetchall()]

        return self._hydrate_tags_batch(results)

    def query(
        self,
        text: Optional[str] = None,
        tags: Optional[List[str]] = None,
        time_start: Optional[int] = None,
        time_end: Optional[int] = None,
        sort_by: str = "latest",
        limit: int = 50,
        offset: int = 0
    ) -> List[Dict[str, Any]]:
        """
        Universal multi-dimensional search:
        - FTS5 trigram substring search across title, tags, AND body text
        - Multi-tag intersection (tags)
        - Temporal boundary gating (time_start, time_end in epoch ms)
        - Deterministic sorting ('latest', 'oldest', 'name', 'size')
        - Zero N+1 batched tag loading
        """
        clauses = []
        params: List[Any] = []
        joins: List[str] = []
        preview_expr = "COALESCE(e.body_preview, '') AS text_preview"

        clean_text = (text or "").strip()
        if clean_text:
            tokens = [t.strip() for t in clean_text.split() if t.strip()]
            if tokens and all(len(t) >= 3 for t in tokens):
                joins.append("JOIN entities_fts fts ON fts.entity_id = e.id")
                clauses.append("entities_fts MATCH ?")
                params.append(self._escape_fts_query(clean_text))
                preview_expr = "COALESCE(SUBSTR(fts.body_text, 1, 240), e.body_preview, '') AS text_preview"
            else:
                joins.append("JOIN entities_fts fts ON fts.entity_id = e.id")
                for tok in tokens:
                    like_pat = f"%{tok}%"
                    clauses.append("(fts.canonical_name LIKE ? OR fts.tag_list LIKE ? OR fts.body_text LIKE ?)")
                    params.extend([like_pat, like_pat, like_pat])
                preview_expr = "COALESCE(SUBSTR(fts.body_text, 1, 240), e.body_preview, '') AS text_preview"

        if tags:
            formatted_tags = [t if t.startswith("#") else f"#{t}" for t in tags]
            placeholders = ",".join("?" for _ in formatted_tags)
            subquery = f"""
            e.id IN (
                SELECT entity_id FROM entity_tags
                WHERE tag_name IN ({placeholders})
                GROUP BY entity_id
                HAVING COUNT(DISTINCT tag_name) = ?
            )
            """
            clauses.append(subquery)
            params.extend(formatted_tags)
            params.append(len(formatted_tags))

        if time_start is not None:
            clauses.append("e.created_at >= ?")
            params.append(time_start)

        if time_end is not None:
            clauses.append("e.created_at <= ?")
            params.append(time_end)

        where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        joins_sql = " ".join(joins)

        order_map = {
            "latest": "e.created_at DESC",
            "oldest": "e.created_at ASC",
            "name": "e.canonical_name ASC",
            "size": "b.byte_size DESC",
        }
        order_sql = order_map.get(sort_by, "e.created_at DESC")

        # Drive from entities_fts when text is present so SQLite uses trigram index first (O(1) PK join to entities)
        if clean_text:
            base_from = f"FROM entities_fts fts JOIN entities e ON e.id = fts.entity_id JOIN blobs b ON b.hash = e.blob_hash"
        else:
            base_from = f"FROM entities e JOIN blobs b ON b.hash = e.blob_hash {joins_sql}"

        sql = f"""
        SELECT e.id, e.canonical_name, e.blob_hash, b.byte_size, b.mime_type, e.created_at, e.updated_at,
               {preview_expr}
        {base_from}
        {where_sql}
        ORDER BY {order_sql}
        LIMIT ? OFFSET ?
        """
        params.extend([limit, offset])

        rconn, lock = self.db.get_read_conn()
        if lock:
            with lock:
                results = [dict(row) for row in rconn.execute(sql, params).fetchall()]
        else:
            results = [dict(row) for row in rconn.execute(sql, params).fetchall()]

        return self._hydrate_tags_batch(results)

    def query_facts(
        self,
        text: Optional[str] = None,
        tags: Optional[List[str]] = None,
        limit: int = 50,
        include_history: bool = False,
    ) -> List[Dict[str, Any]]:
        """Searches knowledge_triples by multi-token text and optional linked-entity tags."""
        clauses: List[str] = []
        params: List[Any] = []
        if not include_history:
            clauses.append("superseded_at IS NULL")

        clean_text = (text or "").strip()
        if clean_text:
            tokens = [t.strip() for t in clean_text.split() if t.strip()]
            for tok in tokens:
                escaped = tok.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                like_pat = f"%{escaped}%"
                clauses.append(
                    "(subject LIKE ? ESCAPE '\\' OR predicate LIKE ? ESCAPE '\\' OR object LIKE ? ESCAPE '\\')"
                )
                params.extend([like_pat, like_pat, like_pat])

        if tags:
            formatted_tags = [t if t.startswith("#") else f"#{t}" for t in tags]
            placeholders = ",".join("?" for _ in formatted_tags)
            clauses.append(
                f"""
                entity_id IN (
                    SELECT entity_id FROM entity_tags
                    WHERE tag_name IN ({placeholders})
                    GROUP BY entity_id
                    HAVING COUNT(DISTINCT tag_name) = ?
                )
                """
            )
            params.extend(formatted_tags)
            params.append(len(formatted_tags))

        where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        sql = (
            "SELECT id, subject, predicate, object, entity_id, created_at, superseded_at, superseded_by "
            f"FROM knowledge_triples {where_sql} ORDER BY created_at DESC LIMIT ?"
        )
        params.append(limit)

        rconn, lock = self.db.get_read_conn()
        if lock:
            with lock:
                return [dict(row) for row in rconn.execute(sql, params).fetchall()]
        return [dict(row) for row in rconn.execute(sql, params).fetchall()]

    def get_full_lineage(self, entity_id: str) -> Dict[str, Any]:
        """
        Performs recursive graph traversal to return complete ancestral lineage
        and all downstream derived children.
        """
        with self.db._lock:
            cursor = self.db.conn.execute(
                "SELECT e.id, e.canonical_name, e.blob_hash, b.byte_size, b.mime_type FROM entities e JOIN blobs b ON b.hash = e.blob_hash WHERE e.id = ?",
                (entity_id,)
            )
            current = cursor.fetchone()
            if not current:
                raise KeyError(f"Entity not found: {entity_id}")

            current_data = dict(current)
            current_data["tags"] = self.db.get_entity_tags(entity_id)

            ancestors = []
            visited = set()
            queue = [entity_id]

            while queue:
                curr_id = queue.pop(0)
                derivations = self.db.get_derivations(curr_id)
                for p in derivations["parents"]:
                    parent_id = p["parent_entity_id"]
                    if parent_id not in visited:
                        visited.add(parent_id)
                        ancestors.append({
                            "entity_id": parent_id,
                            "canonical_name": p["canonical_name"],
                            "blob_hash": p["blob_hash"],
                            "tool_used": p["tool_signature"],
                            "tool_params": p["tool_params"]
                        })
                        queue.append(parent_id)

            descendants = []
            visited_children = set()
            queue = [entity_id]

            while queue:
                curr_id = queue.pop(0)
                derivations = self.db.get_derivations(curr_id)
                for c in derivations["children"]:
                    child_id = c["child_entity_id"]
                    if child_id not in visited_children:
                        visited_children.add(child_id)
                        descendants.append({
                            "entity_id": child_id,
                            "canonical_name": c["canonical_name"],
                            "blob_hash": c["blob_hash"],
                            "tool_used": c["tool_signature"],
                            "tool_params": c["tool_params"]
                        })
                        queue.append(child_id)

        return {
            "entity": current_data,
            "ancestors": ancestors,
            "descendants": descendants
        }
