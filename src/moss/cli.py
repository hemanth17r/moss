"""
TAIGA CLI — Pillar 1: MOSS Librarian Commands.
Isolated from SNOW, FORGE, and MLUE for <30ms cold start and zero bloat.
"""

import argparse
import shutil
import sys
from pathlib import Path
from typing import List, Optional

from ._context import CliContext, CliError, emit, emit_error, open_moss

TEXT_PREVIEW_EXTENSIONS = (".md", ".txt", ".json", ".py", ".js", ".ts", ".csv", ".log", ".yaml", ".yml")
MAX_TEXT_READ_BYTES = 1_048_576


def _normalize_tags(raw_tags: Optional[List[str]]) -> List[str]:
    """Normalizes tag arguments to unique '#tag' strings preserving order."""
    if not raw_tags:
        return []
    seen = set()
    cleaned: List[str] = []
    for raw in raw_tags:
        t = (raw or "").strip()
        if not t:
            continue
        norm = t if t.startswith("#") else f"#{t}"
        key = norm.lower()
        if key not in seen:
            seen.add(key)
            cleaned.append(norm)
    return cleaned


def _read_text_or_stdin(inline_text: Optional[str], required_hint: str) -> str:
    """Returns inline text, or reads piped stdin when '-' or omitted."""
    if inline_text is not None and inline_text != "-":
        return inline_text
    if not sys.stdin.isatty():
        content = sys.stdin.read()
        if content:
            return content
    raise CliError(required_hint, exit_code=1)


MAX_MOSS_NOTE_BYTES = 4096


def _format_tag_names(tags: List[dict]) -> str:
    return " ".join(t["tag_name"] for t in tags) if tags else "(no tags)"


def _cmd_note(args: argparse.Namespace, ctx: CliContext) -> int:
    text = _read_text_or_stdin(args.text, "Provide note text or pipe via stdin (e.g. `taiga moss note \"...\"`).")
    byte_len = len(text.encode("utf-8"))
    if byte_len > MAX_MOSS_NOTE_BYTES and not getattr(args, "allow_long", False):
        raise CliError(
            f"Note exceeds pointer-first limit ({byte_len} B > {MAX_MOSS_NOTE_BYTES} B). "
            "Store a short pointer + moss fact referencing the file on disk, or pass --allow-long.",
            exit_code=1,
        )
    tags = _normalize_tags(args.tag)
    if args.upsert and (not args.title or not args.title.strip()):
        raise CliError("Provide --title when using --upsert.", exit_code=1)

    with open_moss(ctx.root) as (cas, db, ingestion, query):
        existing = db.find_latest_entity_by_name(args.title) if args.upsert else None
        if existing:
            res = ingestion.update_text(
                entity_id=existing["id"],
                new_text=text,
                executed_by="cli_user",
            )
            if tags:
                db.add_tags(existing["id"], [(t, 10, "user") for t in tags])
                query.index_entity(existing["id"])
                res["tags"] = [
                    {"name": t["tag_name"], "confidence": t["confidence"], "origin": t["origin"]}
                    for t in db.get_entity_tags(existing["id"])
                ]
            res["action"] = "updated"
        else:
            res = ingestion.ingest_text(text=text, canonical_name=args.title, tags=tags or None)
            res["action"] = "created"
        res["cas_path"] = str(cas.get_path(res["blob_hash"]))

    tag_line = " ".join(t["name"] for t in res["tags"])
    verb = "Updated" if res["action"] == "updated" else "Saved"
    human = f"{verb} note {res['entity_id'][:8]} ({res['canonical_name']}) in CAS [{tag_line}] -> {res['cas_path']}"
    return emit(res, human, ctx.as_json)


def _cmd_add(args: argparse.Namespace, ctx: CliContext) -> int:
    path = Path(args.file).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")
    user_tags = _normalize_tags(args.tag)
    with open_moss(ctx.root) as (_, db, ingestion, query):
        res = ingestion.ingest_file(path, canonical_name=args.name)
        eid = res["entity_id"]
        if user_tags:
            db.add_tags(eid, [(t, 10, "user") for t in user_tags])
        query.index_entity(eid)
        if user_tags:
            res["tags"] = [
                {"name": t["tag_name"], "confidence": t["confidence"], "origin": t["origin"]}
                for t in db.get_entity_tags(eid)
            ]
    tag_line = " ".join(t["name"] for t in res["tags"])
    human = f"Added {res['entity_id'][:8]} ({res['canonical_name']}, {res['byte_size']} B) [{tag_line}]"
    return emit(res, human, ctx.as_json)


def _cmd_find(args: argparse.Namespace, ctx: CliContext) -> int:
    tags = _normalize_tags(args.tag)
    with open_moss(ctx.root) as (_, _, _, query):
        results = query.query(
            text=args.query,
            tags=tags or None,
            sort_by=args.sort,
            limit=args.limit,
            offset=args.offset,
        )
        facts = query.query_facts(
            text=args.query,
            tags=tags or None,
            limit=args.limit,
        )
    payload = {
        "count": len(results),
        "entities": results,
        "fact_count": len(facts),
        "facts": facts,
    }
    if not results and not facts:
        return emit(payload, "No matching entities or facts found.", ctx.as_json)

    lines = []
    for item in results:
        tag_str = _format_tag_names(item.get("tags", []))
        preview = " ".join((item.get("text_preview") or "").split())
        if len(preview) > 80:
            preview = preview[:77] + "..."
        line = f"{item['id'][:8]}  {item['canonical_name']}  [{tag_str}]"
        if preview:
            line += f"\n          {preview}"
        lines.append(line)
    if facts:
        if lines:
            lines.append("")
        lines.append("[Facts]")
        for fact in facts:
            lines.append(f"{fact['id'][:8]}  ({fact['subject']}, {fact['predicate']}, {fact['object']})")
    return emit(payload, "\n".join(lines), ctx.as_json)


def _load_entity_payload(cas, db, eid: str, include_text: bool = True) -> Optional[dict]:
    """Loads entity metadata, physical CAS path, and optional UTF-8 text preview."""
    entity = db.get_entity(eid)
    if not entity:
        return None
    blob_path = cas.get_path(entity["blob_hash"])
    entity["physical_path"] = str(blob_path) if blob_path else None
    if include_text and blob_path and blob_path.is_file() and entity.get("byte_size", 0) <= MAX_TEXT_READ_BYTES:
        mime = entity.get("mime_type", "")
        name_lower = entity.get("canonical_name", "").lower()
        if mime.startswith("text/") or mime == "application/json" or name_lower.endswith(TEXT_PREVIEW_EXTENSIONS):
            try:
                entity["text"] = blob_path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                pass
    return entity


def _cmd_read(args: argparse.Namespace, ctx: CliContext) -> int:
    with open_moss(ctx.root) as (cas, db, _, _):
        eid = db.resolve_entity_id(args.entity_id)
        entity = _load_entity_payload(cas, db, eid, include_text=True)
        if not entity:
            raise KeyError(f"Entity not found: {args.entity_id}")

    tag_str = _format_tag_names(entity.get("tags", []))
    header = f"{entity['id']}  {entity['canonical_name']}  [{tag_str}]"
    if "text" in entity:
        human = f"{header}\n\n{entity['text']}"
    else:
        human = f"{header}\nPath: {entity.get('physical_path') or 'missing'} ({entity['byte_size']} B, {entity['mime_type']})"
    return emit(entity, human, ctx.as_json)


def _cmd_update(args: argparse.Namespace, ctx: CliContext) -> int:
    new_text: Optional[str] = args.text
    if new_text == "-":
        new_text = _read_text_or_stdin("-", "Provide updated text via stdin.")
    elif new_text is None and args.title is None:
        if not sys.stdin.isatty():
            piped = sys.stdin.read()
            if piped:
                new_text = piped
    if new_text is None and args.title is None:
        raise CliError("Provide --text, --title, or pipe updated text via stdin.", exit_code=1)

    with open_moss(ctx.root) as (cas, db, ingestion, _):
        eid = db.resolve_entity_id(args.entity_id)
        res = ingestion.update_text(
            entity_id=eid,
            new_text=new_text,
            new_title=args.title,
            executed_by="cli_user",
        )
        res["cas_path"] = str(cas.get_path(res["blob_hash"]))
    human = f"Updated {res['entity_id'][:8]} ({res['canonical_name']}) -> {res['cas_path']}"
    return emit(res, human, ctx.as_json)


def _cmd_tag(args: argparse.Namespace, ctx: CliContext) -> int:
    tags = _normalize_tags(args.tags)
    if not tags:
        raise CliError("Provide at least one non-empty tag.", exit_code=1)
    with open_moss(ctx.root) as (_, db, _, query):
        eid = db.resolve_entity_id(args.entity_id)
        db.add_tags(eid, [(t, 10, "user") for t in tags])
        query.index_entity(eid)
        updated = db.get_entity_tags(eid)
    payload = {"entity_id": eid, "tags": updated}
    return emit(payload, f"Tagged {eid[:8]} -> {_format_tag_names(updated)}", ctx.as_json)


def _cmd_untag(args: argparse.Namespace, ctx: CliContext) -> int:
    tags = _normalize_tags(args.tags)
    if not tags:
        raise CliError("Provide at least one non-empty tag.", exit_code=1)
    with open_moss(ctx.root) as (_, db, _, query):
        eid = db.resolve_entity_id(args.entity_id)
        removed = [t for t in tags if db.remove_tag(eid, t)]
        if removed:
            query.index_entity(eid)
        remaining = db.get_entity_tags(eid)
    payload = {"entity_id": eid, "removed": removed, "tags": remaining}
    return emit(payload, f"Untagged {eid[:8]} (removed {len(removed)}) -> {_format_tag_names(remaining)}", ctx.as_json)


def _cmd_tags(args: argparse.Namespace, ctx: CliContext) -> int:
    with open_moss(ctx.root) as (_, db, _, _):
        tags = db.list_tags()
    payload = {"count": len(tags), "tags": tags}
    if not tags:
        return emit(payload, "No tags yet.", ctx.as_json)
    human = "\n".join(f"{t['tag_name']} ({t['count']})" for t in tags)
    return emit(payload, human, ctx.as_json)


def _cmd_rm(args: argparse.Namespace, ctx: CliContext) -> int:
    with open_moss(ctx.root) as (_, db, _, _):
        eid = db.resolve_entity_id(args.entity_id)
        deleted = db.delete_entity(eid)
        if not deleted:
            raise KeyError(f"Entity not found: {args.entity_id}")
    payload = {"entity_id": eid, "deleted": True}
    return emit(payload, f"Removed entity {eid[:8]}", ctx.as_json)


def _cmd_vacuum(args: argparse.Namespace, ctx: CliContext) -> int:
    with open_moss(ctx.root) as (cas, db, _, _):
        orphan_hashes = db.prune_orphan_blobs()
        reclaimed = sum(cas.delete_blob(h) for h in orphan_hashes)
    payload = {"pruned_blobs": len(orphan_hashes), "reclaimed_bytes": reclaimed}
    return emit(payload, f"Pruned {len(orphan_hashes)} orphan blobs ({reclaimed} B reclaimed)", ctx.as_json)


def _cmd_export(args: argparse.Namespace, ctx: CliContext) -> int:
    out_path = Path(args.out_path).expanduser().resolve()
    with open_moss(ctx.root) as (cas, db, _, _):
        try:
            eid = db.resolve_entity_id(args.entity)
        except KeyError:
            found = db.find_latest_entity_by_name(args.entity)
            if not found:
                raise KeyError(f"Entity not found: {args.entity}")
            eid = found["id"]

        entity = db.get_entity(eid)
        if not entity:
            raise KeyError(f"Entity not found: {args.entity}")
        cas_path = cas.get_path(entity["blob_hash"])
        if not cas_path or not cas_path.is_file():
            raise FileNotFoundError(f"CAS blob missing for entity {eid}: {entity['blob_hash']}")

        out_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(cas_path, out_path)

    payload = {
        "entity_id": entity["id"],
        "canonical_name": entity["canonical_name"],
        "blob_hash": entity["blob_hash"],
        "byte_size": entity["byte_size"],
        "cas_path": str(cas_path),
        "exported_path": str(out_path),
    }
    human = f"Exported {entity['id'][:8]} ({entity['canonical_name']}) -> {out_path}"
    return emit(payload, human, ctx.as_json)


def _cmd_fact_set(args: argparse.Namespace, ctx: CliContext) -> int:
    subj = (args.subject or "").strip()
    pred = (args.predicate or "").strip()
    obj = (args.object or "").strip()
    if not subj or not pred or not obj:
        raise CliError("Subject, predicate, and object must be non-empty.", exit_code=1)

    with open_moss(ctx.root) as (_, db, _, _):
        eid = db.resolve_entity_id(args.entity) if args.entity else None
        if args.replace:
            info = db.replace_triple(subj, pred, obj, entity_id=eid)
            triple_id, replaced = info["id"], info["replaced"]
        else:
            triple_id = db.add_triple(subj, pred, obj, entity_id=eid)
            replaced = 0

    payload = {
        "id": triple_id,
        "subject": subj,
        "predicate": pred,
        "object": obj,
        "entity_id": eid,
        "replaced": replaced,
    }
    suffix = f" (replaced {replaced})" if replaced else ""
    human = f"Saved fact {triple_id[:8]}: ({subj}, {pred}, {obj}){suffix}"
    return emit(payload, human, ctx.as_json)


def _cmd_fact_list(args: argparse.Namespace, ctx: CliContext) -> int:
    with open_moss(ctx.root) as (_, db, _, _):
        triples = db.get_triples(
            subject=args.subject,
            object_val=args.object,
            predicate=args.predicate,
            include_history=args.history,
        )
    payload = {"count": len(triples), "triples": triples}
    if not triples:
        return emit(payload, "No matching facts found.", ctx.as_json)
    lines = []
    for t in triples:
        tag = " [superseded]" if t.get("superseded_at") is not None else ""
        lines.append(f"{t['id'][:8]}  ({t['subject']}, {t['predicate']}, {t['object']}){tag}")
    return emit(payload, "\n".join(lines), ctx.as_json)


def _cmd_fact_rm(args: argparse.Namespace, ctx: CliContext) -> int:
    candidate = (args.triple_id or "").strip()
    if not candidate:
        raise CliError("Triple ID cannot be empty.", exit_code=1)
    with open_moss(ctx.root) as (_, db, _, _):
        target_id = candidate
        deleted = db.delete_triple(target_id)
        if not deleted and len(candidate) >= 4:
            matches = [t["id"] for t in db.get_triples() if t["id"].startswith(candidate)]
            if len(matches) > 1:
                raise ValueError(f"Ambiguous triple ID prefix '{candidate}'; provide more characters")
            if len(matches) == 1:
                target_id = matches[0]
                deleted = db.delete_triple(target_id)
        if not deleted:
            raise KeyError(f"Fact not found: {args.triple_id}")
    payload = {"id": target_id, "deleted": True}
    return emit(payload, f"Removed fact {target_id[:8]}", ctx.as_json)


def _cmd_profile(args: argparse.Namespace, ctx: CliContext) -> int:
    """Returns Level-1 subject facts plus deduplicated linked entities (Level-2 text with --full)."""
    subject = (args.subject or "").strip()
    if not subject:
        raise CliError("Subject cannot be empty.", exit_code=1)

    with open_moss(ctx.root) as (cas, db, _, _):
        triples = db.get_triples(subject=subject, include_history=args.history)
        entities = []
        seen_eids = set()
        for t in triples:
            eid = t.get("entity_id")
            if not eid or eid in seen_eids:
                continue
            seen_eids.add(eid)
            loaded = _load_entity_payload(cas, db, eid, include_text=args.full)
            if loaded:
                entities.append(loaded)

    payload = {
        "subject": subject,
        "fact_count": len(triples),
        "entity_count": len(entities),
        "facts": triples,
        "entities": entities,
    }
    if not triples:
        return emit(payload, f"No profile found for '{subject}'.", ctx.as_json)

    lines = [f"Profile: {subject} ({len(triples)} facts, {len(entities)} linked docs)"]
    for t in triples:
        tag = " [superseded]" if t.get("superseded_at") is not None else ""
        lines.append(f"  {t['predicate']}: {t['object']}{tag}")
    for e in entities:
        tag_str = _format_tag_names(e.get("tags", []))
        lines.append(f"  -> [{e['id'][:8]}] {e['canonical_name']} ({e['byte_size']} B) [{tag_str}]")
        if args.full and "text" in e:
            lines.append(e["text"].rstrip())
    return emit(payload, "\n".join(lines), ctx.as_json)


def register(subparsers: argparse._SubParsersAction, common: argparse.ArgumentParser) -> None:
    """Registers the `taiga moss` command group and its 11 subcommands."""
    moss_parser = subparsers.add_parser(
        "moss",
        parents=[common],
        help="MOSS Librarian: notes, files, multi-tag search, and CAS storage",
        description="MOSS Librarian: Git-inspired CAS storage, notes, multi-tag search, and vacuum.",
    )
    moss_sub = moss_parser.add_subparsers(dest="moss_cmd", metavar="<command>")
    moss_parser.set_defaults(handler=lambda _args, _ctx: (moss_parser.print_help(), 0)[1])

    p_note = moss_sub.add_parser("note", parents=[common], help="Save a text note (inline or stdin)")
    p_note.add_argument("text", nargs="?", default=None, help="Note body (omit or '-' to read stdin)")
    p_note.add_argument("--title", default=None, help="Optional note title (e.g. Architecture.md)")
    p_note.add_argument("--tag", action="append", default=[], help="Tag to attach (repeatable)")
    p_note.add_argument("--upsert", action="store_true", help="Update latest existing note with matching --title")
    p_note.add_argument("--allow-long", action="store_true", help="Bypass the 4 KB pointer-first note size guardrail")
    p_note.set_defaults(handler=_cmd_note)

    p_add = moss_sub.add_parser("add", parents=[common], help="Ingest a physical file into MOSS CAS")
    p_add.add_argument("file", help="Path to file to ingest")
    p_add.add_argument("--name", default=None, help="Optional canonical filename override")
    p_add.add_argument("--tag", action="append", default=[], help="Tag to attach (repeatable)")
    p_add.set_defaults(handler=_cmd_add)

    p_find = moss_sub.add_parser("find", parents=[common], help="Search notes/files by text and multi-tag intersection")
    p_find.add_argument("query", nargs="?", default=None, help="Full-text query across titles, tags, and bodies")
    p_find.add_argument("--tag", action="append", default=[], help="Required tag filter (repeatable for AND intersection)")
    p_find.add_argument("--sort", choices=["latest", "oldest", "name", "size"], default="latest", help="Sort order")
    p_find.add_argument("--limit", type=int, default=50, help="Max results")
    p_find.add_argument("--offset", type=int, default=0, help="Pagination offset")
    p_find.set_defaults(handler=_cmd_find)

    p_read = moss_sub.add_parser("read", parents=[common], help="Read full note text or file metadata by ID/prefix")
    p_read.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_read.set_defaults(handler=_cmd_read)

    p_update = moss_sub.add_parser("update", parents=[common], help="Update a note body/title while preserving CAS history")
    p_update.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_update.add_argument("--text", default=None, help="Updated note text (or '-' for stdin)")
    p_update.add_argument("--title", default=None, help="Updated note title")
    p_update.set_defaults(handler=_cmd_update)

    p_tag = moss_sub.add_parser("tag", parents=[common], help="Add one or more tags to an entity")
    p_tag.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_tag.add_argument("tags", nargs="+", help="Tags to add")
    p_tag.set_defaults(handler=_cmd_tag)

    p_untag = moss_sub.add_parser("untag", parents=[common], help="Remove one or more tags from an entity")
    p_untag.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_untag.add_argument("tags", nargs="+", help="Tags to remove")
    p_untag.set_defaults(handler=_cmd_untag)

    p_tags = moss_sub.add_parser("tags", parents=[common], help="List all tags with entity counts")
    p_tags.set_defaults(handler=_cmd_tags)

    p_rm = moss_sub.add_parser("rm", parents=[common], help="Delete an entity from the ledger")
    p_rm.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_rm.set_defaults(handler=_cmd_rm)

    p_vacuum = moss_sub.add_parser("vacuum", parents=[common], help="Reclaim unreferenced orphan CAS blobs")
    p_vacuum.set_defaults(handler=_cmd_vacuum)

    p_export = moss_sub.add_parser("export", parents=[common], help="Export a CAS entity to a physical file")
    p_export.add_argument("entity", help="Entity UUID, >=4-char prefix, or exact canonical_name")
    p_export.add_argument("out_path", help="Destination file path")
    p_export.set_defaults(handler=_cmd_export)

    p_fact = moss_sub.add_parser("fact", parents=[common], help="Manage structured knowledge_triples facts")
    fact_sub = p_fact.add_subparsers(dest="fact_cmd", metavar="<fact-cmd>")
    p_fact.set_defaults(handler=lambda _args, _ctx: (p_fact.print_help(), 0)[1])

    p_fact_set = fact_sub.add_parser("set", parents=[common], help="Record a (subject, predicate, object) fact")
    p_fact_set.add_argument("subject", help="Subject (e.g. Hemanth)")
    p_fact_set.add_argument("predicate", help="Predicate/attribute (e.g. github)")
    p_fact_set.add_argument("object", help="Object/value (e.g. hemanth17r)")
    p_fact_set.add_argument("--entity", default=None, help="Optional linked entity UUID or prefix")
    p_fact_set.add_argument("--replace", action="store_true", help="Replace existing facts with same (subject, predicate)")
    p_fact_set.set_defaults(handler=_cmd_fact_set)

    p_fact_list = fact_sub.add_parser("list", parents=[common], help="Query stored facts")
    p_fact_list.add_argument("subject", nargs="?", default=None, help="Optional subject filter")
    p_fact_list.add_argument("--predicate", default=None, help="Optional predicate filter")
    p_fact_list.add_argument("--object", default=None, help="Optional object filter")
    p_fact_list.add_argument("--history", action="store_true", help="Include superseded historical facts")
    p_fact_list.set_defaults(handler=_cmd_fact_list)

    p_fact_rm = fact_sub.add_parser("rm", parents=[common], help="Delete a fact by ID or >=4-char prefix")
    p_fact_rm.add_argument("triple_id", help="Triple UUID or unique >=4-char prefix")
    p_fact_rm.set_defaults(handler=_cmd_fact_rm)

    p_profile = moss_sub.add_parser("profile", parents=[common], help="Progressive-disclosure lookup: facts + linked doc metadata (--full for body)")
    p_profile.add_argument("subject", help="Subject name (e.g. forge_streamer, TAIGA)")
    p_profile.add_argument("--full", action="store_true", help="Also load full text of linked markdown/text entities")
    p_profile.add_argument("--history", action="store_true", help="Include superseded historical facts")
    p_profile.set_defaults(handler=_cmd_profile)


def build_parser() -> argparse.ArgumentParser:
    root_common = argparse.ArgumentParser(add_help=False)
    root_common.add_argument("--root", default=None, help="Override MOSS storage root (default: ~/.moss)")
    root_common.add_argument("--json", action="store_true", dest="as_json", help="Emit structured JSON output")

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--root", default=argparse.SUPPRESS, help="Override MOSS storage root (default: ~/.moss)")
    common.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS, help="Emit structured JSON output")

    parser = argparse.ArgumentParser(
        prog="moss",
        parents=[root_common],
        description="MOSS: Local-first SQLite WAL + SHA-256 CAS + knowledge-triple memory.",
    )
    sub = parser.add_subparsers(dest="cmd", metavar="<command>")
    parser.set_defaults(handler=lambda _args, _ctx: (parser.print_help(), 0)[1])

    # Register all subcommands directly under top-level `moss`
    p_note = sub.add_parser("note", parents=[common], help="Save a text note (inline or stdin)")
    p_note.add_argument("text", nargs="?", default=None, help="Note body (omit or '-' to read stdin)")
    p_note.add_argument("--title", default=None, help="Optional note title (e.g. Architecture.md)")
    p_note.add_argument("--tag", action="append", default=[], help="Tag to attach (repeatable)")
    p_note.add_argument("--upsert", action="store_true", help="Update latest existing note with matching --title")
    p_note.add_argument("--allow-long", action="store_true", help="Bypass the 4 KB pointer-first note size guardrail")
    p_note.set_defaults(handler=_cmd_note)

    p_add = sub.add_parser("add", parents=[common], help="Ingest a physical file into MOSS CAS")
    p_add.add_argument("file", help="Path to file to ingest")
    p_add.add_argument("--name", default=None, help="Optional canonical filename override")
    p_add.add_argument("--tag", action="append", default=[], help="Tag to attach (repeatable)")
    p_add.set_defaults(handler=_cmd_add)

    p_find = sub.add_parser("find", parents=[common], help="Search notes/files by text and multi-tag intersection")
    p_find.add_argument("query", nargs="?", default=None, help="Full-text query across titles, tags, and bodies")
    p_find.add_argument("--tag", action="append", default=[], help="Required tag filter (repeatable for AND intersection)")
    p_find.add_argument("--sort", choices=["latest", "oldest", "name", "size"], default="latest", help="Sort order")
    p_find.add_argument("--limit", type=int, default=50, help="Max results")
    p_find.add_argument("--offset", type=int, default=0, help="Pagination offset")
    p_find.set_defaults(handler=_cmd_find)

    p_read = sub.add_parser("read", parents=[common], help="Read full note text or file metadata by ID/prefix")
    p_read.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_read.set_defaults(handler=_cmd_read)

    p_update = sub.add_parser("update", parents=[common], help="Update a note body/title while preserving CAS history")
    p_update.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_update.add_argument("--text", default=None, help="Updated note text (or '-' for stdin)")
    p_update.add_argument("--title", default=None, help="Updated note title")
    p_update.set_defaults(handler=_cmd_update)

    p_tag = sub.add_parser("tag", parents=[common], help="Add one or more tags to an entity")
    p_tag.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_tag.add_argument("tags", nargs="+", help="Tags to add")
    p_tag.set_defaults(handler=_cmd_tag)

    p_untag = sub.add_parser("untag", parents=[common], help="Remove one or more tags from an entity")
    p_untag.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_untag.add_argument("tags", nargs="+", help="Tags to remove")
    p_untag.set_defaults(handler=_cmd_untag)

    p_tags = sub.add_parser("tags", parents=[common], help="List all tags with entity counts")
    p_tags.set_defaults(handler=_cmd_tags)

    p_rm = sub.add_parser("rm", parents=[common], help="Delete an entity from the ledger")
    p_rm.add_argument("entity_id", help="Entity UUID or unique >=4-char prefix")
    p_rm.set_defaults(handler=_cmd_rm)

    p_vacuum = sub.add_parser("vacuum", parents=[common], help="Reclaim unreferenced orphan CAS blobs")
    p_vacuum.set_defaults(handler=_cmd_vacuum)

    p_export = sub.add_parser("export", parents=[common], help="Export a CAS entity to a physical file")
    p_export.add_argument("entity", help="Entity UUID, >=4-char prefix, or exact canonical_name")
    p_export.add_argument("out_path", help="Destination file path")
    p_export.set_defaults(handler=_cmd_export)

    p_fact = sub.add_parser("fact", parents=[common], help="Manage structured knowledge_triples facts")
    fact_sub = p_fact.add_subparsers(dest="fact_cmd", metavar="<fact-cmd>")
    p_fact.set_defaults(handler=lambda _args, _ctx: (p_fact.print_help(), 0)[1])

    p_fact_set = fact_sub.add_parser("set", parents=[common], help="Record a (subject, predicate, object) fact")
    p_fact_set.add_argument("subject", help="Subject (e.g. Hemanth)")
    p_fact_set.add_argument("predicate", help="Predicate/attribute (e.g. github)")
    p_fact_set.add_argument("object", help="Object/value (e.g. hemanth17r)")
    p_fact_set.add_argument("--entity", default=None, help="Optional linked entity UUID or prefix")
    p_fact_set.add_argument("--replace", action="store_true", help="Replace existing facts with same (subject, predicate)")
    p_fact_set.set_defaults(handler=_cmd_fact_set)

    p_fact_list = fact_sub.add_parser("list", parents=[common], help="Query stored facts")
    p_fact_list.add_argument("subject", nargs="?", default=None, help="Optional subject filter")
    p_fact_list.add_argument("--predicate", default=None, help="Optional predicate filter")
    p_fact_list.add_argument("--object", default=None, help="Optional object filter")
    p_fact_list.add_argument("--history", action="store_true", help="Include superseded historical facts")
    p_fact_list.set_defaults(handler=_cmd_fact_list)

    p_fact_rm = fact_sub.add_parser("rm", parents=[common], help="Delete a fact by ID or >=4-char prefix")
    p_fact_rm.add_argument("triple_id", help="Triple UUID or unique >=4-char prefix")
    p_fact_rm.set_defaults(handler=_cmd_fact_rm)

    p_profile = sub.add_parser("profile", parents=[common], help="Progressive-disclosure lookup: facts + linked doc metadata")
    p_profile.add_argument("subject", help="Subject name (e.g. TAIGA, Hemanth)")
    p_profile.add_argument("--full", action="store_true", help="Also load full text of linked markdown/text entities")
    p_profile.add_argument("--history", action="store_true", help="Include superseded historical facts")
    p_profile.set_defaults(handler=_cmd_profile)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    ctx = CliContext(root=args.root, as_json=bool(args.as_json))
    try:
        return int(args.handler(args, ctx))
    except CliError as exc:
        return emit_error(exc.message, ctx.as_json, exc.exit_code)
    except Exception as exc:
        return emit_error(str(exc), ctx.as_json, 1)


if __name__ == "__main__":
    raise SystemExit(main())