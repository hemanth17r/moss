"""
Unit tests for MOSS Ingestion Engine (ingest.py).
Verifies deterministic micro-metadata tagging, orthogonal axes, and confidence thresholds.
"""

import unittest
import tempfile
import shutil
import time
from pathlib import Path
from moss.cas import CASEngine
from moss.db import MossDB
from moss.ingest import IngestionEngine


class TestIngestionEngine(unittest.TestCase):
    def setUp(self):
        self.test_dir = Path(tempfile.mkdtemp())
        self.cas = CASEngine(self.test_dir / "cas")
        self.db = MossDB(self.test_dir / "test.db")
        self.engine = IngestionEngine(self.cas, self.db, device_node="realme")

    def tearDown(self):
        self.db.close()
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_deterministic_screen_recording_with_known_project(self):
        # Create a sample screen recording file for HelpHive
        video_path = self.test_dir / "helphive_tutorial_screen_rec.mp4"
        video_path.write_bytes(b"MOCK_MP4_DATA_BYTES" * 100)

        start = time.perf_counter()
        result = self.engine.ingest_file(video_path)
        elapsed_ms = (time.perf_counter() - start) * 1000

        self.assertLess(elapsed_ms, 100.0, "Ingestion must complete in sub-100 milliseconds")
        self.assertTrue(result["is_new_blob"])
        self.assertFalse(result["needs_enrichment"], "Known project must not trigger enrichment")

        tag_names = [t["name"] for t in result["tags"]]
        self.assertIn("#screen_rec", tag_names)
        self.assertIn("#raw", tag_names)
        self.assertIn("#realme", tag_names)
        self.assertIn("#helphive", tag_names)

        # Assert confidence scores
        conf_dict = {t["name"]: t["confidence"] for t in result["tags"]}
        self.assertEqual(conf_dict["#screen_rec"], 10)
        self.assertEqual(conf_dict["#raw"], 10)
        self.assertEqual(conf_dict["#realme"], 10)
        self.assertEqual(conf_dict["#helphive"], 9)

    def test_unknown_project_triggers_needs_enrichment(self):
        # File with no known project keyword in name
        video_path = self.test_dir / "random_clip.mp4"
        video_path.write_bytes(b"ANONYMOUS_DATA")

        result = self.engine.ingest_file(video_path)
        self.assertTrue(result["needs_enrichment"], "Ambiguous project must flag needs_enrichment")

        tag_names = [t["name"] for t in result["tags"]]
        self.assertIn("#project_unknown", tag_names)

        # Verify low-confidence entity query catches this
        low_conf = self.db.get_low_confidence_entities(threshold=7)
        self.assertIn(result["entity_id"], low_conf)

    def test_clean_lifecycle_stage_detection(self):
        # File output by FORGE with _clean tag
        clean_path = self.test_dir / "spurkle_checkout_clean.mp4"
        clean_path.write_bytes(b"CLEAN_EDITED_VIDEO")

        result = self.engine.ingest_file(clean_path)
        tag_names = [t["name"] for t in result["tags"]]
        self.assertIn("#clean", tag_names)
        self.assertNotIn("#raw", tag_names)

    def test_ingest_raw_text_note(self):
        note_text = "# Hemanth's Daily Note\nAttended college with John, discussed computer architecture."
        result = self.engine.ingest_text(note_text, canonical_name="college_notes.md")

        self.assertTrue(result["is_new_blob"])
        self.assertEqual(result["canonical_name"], "college_notes.md")
        self.assertEqual(result["mime_type"], "text/markdown")

        # Verify CAS storage and bit-level retrieval
        cas_path = self.cas.get_path(result["blob_hash"])
        self.assertIsNotNone(cas_path)
        self.assertEqual(cas_path.read_text(encoding="utf-8"), note_text)

        # Verify tags
        tag_names = [t["name"] for t in result["tags"]]
        self.assertIn("#document", tag_names)
        self.assertIn("#note", tag_names)
        self.assertIn("#realme", tag_names)


if __name__ == "__main__":
    unittest.main()
