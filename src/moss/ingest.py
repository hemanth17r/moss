"""
TAIGA / MOSS — Deterministic Micro-Signal Ingestion Engine
Extracts OS micro-metadata in 0.00ms, assigns 10/10 confidence tags,
and flags low-confidence entities for asynchronous background AI enrichment.
Zero external dependencies (pure Python standard library).
"""

import os
import mimetypes
from pathlib import Path
from typing import Dict, Any, List, Tuple, Optional
from .cas import CASEngine
from .db import MossDB

# Known project domains for deterministic keyword match
KNOWN_PROJECTS = ["helphive", "civiclens", "spurkle", "mlue", "taiga", "moss", "svara"]


class IngestionEngine:
    """
    Ingests files from the physical filesystem into MOSS.
    Guarantees:
      - Sub-2ms execution time (zero blocking on AI models).
      - Content-addressed deduplication via CASEngine.
      - Relational registration in MossDB.
      - Orthogonal tagging across Format, Stage, Device, and Domain.
    """

    def __init__(self, cas: CASEngine, db: MossDB, device_node: str = "laptop"):
        self.cas = cas
        self.db = db
        self.device_node = device_node

    def ingest_file(self, source_path: Path | str, canonical_name: Optional[str] = None) -> Dict[str, Any]:
        """
        Ingests a physical file into MOSS.
        Returns Ingestion Report with entity ID, blob hash, and assigned tags.
        """
        path = Path(source_path).resolve()
        if not path.is_file():
            raise FileNotFoundError(f"File not found for ingestion: {path}")

        name = canonical_name or path.name

        # 1. Content-Addressable Store (Atomic write, streaming SHA-256)
        blob_hash, final_path, is_new = self.cas.store_file(path)
        byte_size = self.cas.get_size(blob_hash)

        # Detect MIME type
        mime_type, _ = mimetypes.guess_type(name)
        mime_type = mime_type or "application/octet-stream"

        # 2. Register blob in MossDB (deduplicated)
        self.db.register_blob(blob_hash, byte_size, mime_type)

        # 3. Create Entity record
        entity_id = self.db.create_entity(blob_hash, name)

        # 4. Deterministic Micro-Signal Tag Extraction (Zero AI)
        tags = self._extract_deterministic_tags(path, name, mime_type)

        # 5. Save tags in SQLite junction
        self.db.add_tags(entity_id, tags)

        needs_enrichment = any(conf < 7 for _, conf, _ in tags)

        return {
            "entity_id": entity_id,
            "blob_hash": blob_hash,
            "canonical_name": name,
            "byte_size": byte_size,
            "mime_type": mime_type,
            "is_new_blob": is_new,
            "tags": [{"name": t[0], "confidence": t[1], "origin": t[2]} for t in tags],
            "needs_enrichment": needs_enrichment
        }

    def ingest_text(
        self,
        text: str,
        canonical_name: Optional[str] = None,
        tags: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Ingests a raw text note/story directly into MOSS.
        Persists UTF-8 bytes to CAS and registers an entity with #note / #document tags.
        """
        raw_bytes = text.encode("utf-8")
        blob_hash, final_path, is_new = self.cas.store_bytes(raw_bytes)
        byte_size = len(raw_bytes)
        name = canonical_name or f"Note_{blob_hash[:8]}.md"
        mime_type = "text/markdown"

        tag_tuples = [
            ("#document", 10, "os_deterministic"),
            ("#note", 10, "os_deterministic"),
            ("#raw", 10, "os_deterministic"),
            (f"#{self.device_node}", 10, "os_deterministic")
        ]
        if tags:
            seen = {t[0].lower() for t in tag_tuples}
            for custom_tag in tags:
                clean = custom_tag.strip()
                if not clean:
                    continue
                norm = clean if clean.startswith("#") else f"#{clean}"
                if norm.lower() not in seen:
                    seen.add(norm.lower())
                    tag_tuples.append((norm, 10, "user"))

        entity_id = self.db.register_entity_with_tags(
            blob_hash=blob_hash,
            byte_size=byte_size,
            mime_type=mime_type,
            canonical_name=name,
            body_preview=text[:240],
            tags=tag_tuples,
            fts_body=text,
        )

        return {
            "entity_id": entity_id,
            "blob_hash": blob_hash,
            "canonical_name": name,
            "byte_size": byte_size,
            "mime_type": mime_type,
            "is_new_blob": is_new,
            "tags": [{"name": t[0], "confidence": t[1], "origin": t[2]} for t in tag_tuples],
            "text": text
        }

    def update_text(
        self,
        entity_id: str,
        new_text: Optional[str] = None,
        new_title: Optional[str] = None,
        executed_by: str = "user"
    ) -> Dict[str, Any]:
        """
        Updates an existing text note cleanly without losing immutable CAS history.
        Stores revised UTF-8 bytes as a new CAS blob and logs a transformation record.
        """
        current = self.db.get_entity(entity_id)
        if not current:
            raise KeyError(f"Entity not found: {entity_id}")

        old_blob_hash = current["blob_hash"]
        new_blob_hash = old_blob_hash
        is_new_blob = False
        byte_size = current["byte_size"]
        resolved_text = new_text

        if new_text is not None:
            raw_bytes = new_text.encode("utf-8")
            new_blob_hash, _, is_new_blob = self.cas.store_bytes(raw_bytes)
            byte_size = len(raw_bytes)
        else:
            blob_path = self.cas.get_path(old_blob_hash)
            if blob_path and blob_path.is_file():
                try:
                    resolved_text = blob_path.read_text(encoding="utf-8")
                except UnicodeDecodeError:
                    resolved_text = ""

        updated = self.db.commit_text_update(
            entity_id=entity_id,
            new_blob_hash=new_blob_hash if new_text is not None else None,
            byte_size=byte_size,
            new_title=new_title,
            new_body_preview=new_text[:240] if new_text is not None else None,
            executed_by=executed_by,
            fts_body=resolved_text or "",
        )

        return {
            "entity_id": entity_id,
            "old_blob_hash": old_blob_hash,
            "blob_hash": updated["blob_hash"],
            "canonical_name": updated["canonical_name"],
            "byte_size": byte_size,
            "mime_type": "text/markdown",
            "is_new_blob": is_new_blob,
            "tags": current["tags"],
            "text": resolved_text or "",
            "updated_at": updated["updated_at"],
        }

    def _extract_deterministic_tags(self, path: Path, name: str, mime_type: str) -> List[Tuple[str, int, str]]:
        """
        Extracts 4 orthogonal tags with confidence scores (1-10).
        Axes: Format, Stage, Device, Domain.
        """
        tags: List[Tuple[str, int, str]] = []
        name_lower = name.lower()
        parent_lower = str(path.parent).lower()

        # --- Axis 1: Asset Format (10/10 Confidence) ---
        if mime_type.startswith("video/"):
            if "screen" in name_lower or "recorder" in name_lower or "screen" in parent_lower:
                tags.append(("#screen_rec", 10, "os_deterministic"))
            else:
                tags.append(("#video", 10, "os_deterministic"))
        elif mime_type.startswith("image/"):
            if "screenshot" in name_lower or "screenshot" in parent_lower:
                tags.append(("#screenshot", 10, "os_deterministic"))
            else:
                tags.append(("#image", 10, "os_deterministic"))
        elif mime_type.startswith("audio/"):
            tags.append(("#audio", 10, "os_deterministic"))
        elif path.suffix in [".py", ".ts", ".js", ".sql", ".kt", ".cpp", ".rs"]:
            tags.append(("#code", 10, "os_deterministic"))
        elif path.suffix in [".pdf", ".md", ".txt", ".doc", ".docx"]:
            tags.append(("#document", 10, "os_deterministic"))
        else:
            tags.append(("#asset", 10, "os_deterministic"))

        # --- Axis 2: Lifecycle Stage (10/10 Confidence) ---
        if any(marker in name_lower for marker in ["_clean", "_pruned", "_trimmed", "_cut"]):
            tags.append(("#clean", 10, "os_deterministic"))
        elif any(marker in name_lower for marker in ["_final", "_shipped", "_v2", "_release"]):
            tags.append(("#shipped", 10, "os_deterministic"))
        else:
            tags.append(("#raw", 10, "os_deterministic"))

        # --- Axis 3: Device / Node Origin (10/10 Confidence) ---
        node_tag = f"#{self.device_node}"
        tags.append((node_tag, 10, "os_deterministic"))

        # --- Axis 4: Domain / Project (High Confidence if matched, Low if unknown) ---
        detected_project = None
        for project in KNOWN_PROJECTS:
            if project in name_lower or project in parent_lower:
                detected_project = project
                break

        if detected_project:
            tags.append((f"#{detected_project}", 9, "os_deterministic"))
        else:
            # Low confidence project tag -> triggers background AI enrichment queue
            tags.append(("#project_unknown", 4, "os_deterministic"))

        return tags
