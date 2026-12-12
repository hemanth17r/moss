"""
Unit tests for MOSS Query Engine (query.py).
Verifies FTS5 trigram search, multi-tag intersection, and recursive lineage graph walks.
"""

import unittest
import tempfile
import shutil
import time
from pathlib import Path
from moss.cas import CASEngine
from moss.db import MossDB
from moss.query import QueryEngine


class TestQueryEngine(unittest.TestCase):
    def setUp(self):
        self.test_dir = Path(tempfile.mkdtemp())
        self.cas = CASEngine(self.test_dir / "cas")
        self.db = MossDB(self.test_dir / "test.db")
        self.query = QueryEngine(self.db)

    def tearDown(self):
        self.db.close()
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_fts5_trigram_search_speed(self):
        # Insert a sample entity
        h, _, _ = self.cas.store_bytes(b"DATA_PAYLOAD_TEST")
        self.db.register_blob(h, len(b"DATA_PAYLOAD_TEST"), "text/plain")
        e_id = self.db.create_entity(h, "helphive_investor_pitch.md")
        self.db.add_tag(e_id, "helphive", 10, "os_deterministic")
        self.db.add_tag(e_id, "pitch", 10, "os_deterministic")

        # Index in FTS5
        self.query.index_entity(e_id)

        # Trigram substring search (partial match)
        start = time.perf_counter()
        results = self.query.search_text("invest")
        elapsed_ms = (time.perf_counter() - start) * 1000

        self.assertLess(elapsed_ms, 10.0, "FTS5 query must execute in sub-10ms")
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["id"], e_id)
        self.assertEqual(results[0]["canonical_name"], "helphive_investor_pitch.md")

    def test_multi_tag_intersection(self):
        # Entity 1: #helphive + #raw
        h1, _, _ = self.cas.store_bytes(b"PAYLOAD_1")
        self.db.register_blob(h1, 9)
        e1 = self.db.create_entity(h1, "file1.mp4")
        self.db.add_tag(e1, "helphive", 10, "os")
        self.db.add_tag(e1, "raw", 10, "os")

        # Entity 2: #helphive + #clean
        h2, _, _ = self.cas.store_bytes(b"PAYLOAD_2")
        self.db.register_blob(h2, 9)
        e2 = self.db.create_entity(h2, "file2.mp4")
        self.db.add_tag(e2, "helphive", 10, "os")
        self.db.add_tag(e2, "clean", 10, "os")

        # Entity 3: #spurkle + #clean
        h3, _, _ = self.cas.store_bytes(b"PAYLOAD_3")
        self.db.register_blob(h3, 9)
        e3 = self.db.create_entity(h3, "file3.mp4")
        self.db.add_tag(e3, "spurkle", 10, "os")
        self.db.add_tag(e3, "clean", 10, "os")

        # Query intersection: #helphive AND #clean
        results = self.query.query_by_tags(["helphive", "clean"])
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["id"], e2)

    def test_recursive_lineage_graph_walk(self):
        # 3-Generation Lineage: Raw -> Clean -> Subtitled
        # 1. Raw
        h_raw, _, _ = self.cas.store_bytes(b"RAW_VIDEO_BYTES")
        self.db.register_blob(h_raw, 15)
        e_raw = self.db.create_entity(h_raw, "raw.mp4")

        # 2. Clean (FORGE silence cut)
        h_clean, _, _ = self.cas.store_bytes(b"CLEAN_VIDEO_BYTES")
        self.db.register_blob(h_clean, 17)
        e_clean = self.db.create_entity(h_clean, "clean.mp4")
        self.db.record_derivation(e_raw, e_clean, "forge_silence_cut_v1", {"db_gate": -30})

        # 3. Subtitled (FORGE captions)
        h_sub, _, _ = self.cas.store_bytes(b"SUBTITLED_VIDEO_BYTES")
        self.db.register_blob(h_sub, 21)
        e_sub = self.db.create_entity(h_sub, "subtitled.mp4")
        self.db.record_derivation(e_clean, e_sub, "forge_subtitles_v1", {"lang": "en"})

        # Inspect lineage from the middle child (clean.mp4)
        lineage_clean = self.query.get_full_lineage(e_clean)
        self.assertEqual(len(lineage_clean["ancestors"]), 1)
        self.assertEqual(lineage_clean["ancestors"][0]["entity_id"], e_raw)
        self.assertEqual(len(lineage_clean["descendants"]), 1)
        self.assertEqual(lineage_clean["descendants"][0]["entity_id"], e_sub)

        # Inspect lineage from the leaf child (subtitled.mp4)
        lineage_sub = self.query.get_full_lineage(e_sub)
        self.assertEqual(len(lineage_sub["ancestors"]), 2)  # Found both clean and raw!
        ancestor_ids = [a["entity_id"] for a in lineage_sub["ancestors"]]
        self.assertIn(e_clean, ancestor_ids)
        self.assertIn(e_raw, ancestor_ids)


if __name__ == "__main__":
    unittest.main()
