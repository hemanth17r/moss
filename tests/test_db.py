"""
Unit tests for MOSS SQLite Relational Ledger (db.py).
Tests ACID transactions, Foreign Keys, derivations, and tag confidence scoring.
"""

import unittest
import sqlite3
from moss.db import MossDB


class TestMossDB(unittest.TestCase):
    def setUp(self):
        # In-memory SQLite database for sub-10ms test execution
        self.db = MossDB(":memory:")

    def tearDown(self):
        self.db.close()

    def test_blob_and_entity_fk_integrity(self):
        blob_hash = "3a9f8b2c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a"
        # Register blob in ledger
        self.assertTrue(self.db.register_blob(blob_hash, byte_size=1048576, mime_type="video/mp4"))
        # Re-registering identical hash returns False (SSOT deduplication)
        self.assertFalse(self.db.register_blob(blob_hash, byte_size=1048576, mime_type="video/mp4"))

        # Create entity pointing to the blob
        entity_id = self.db.create_entity(blob_hash, "raw_screen_recording.mp4")
        self.assertTrue(bool(entity_id))

        # Assert foreign key constraint blocks non-existent blob
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.create_entity("non_existent_hash", "ghost.mp4")

    def test_orthogonal_tags_and_confidence(self):
        blob_hash = "111122223333444455556666777788889999aaaabbbbccccddddeeeeffff0000"
        self.db.register_blob(blob_hash, 500000)
        e_id = self.db.create_entity(blob_hash, "pitch_demo.mp4")

        # Add 10/10 deterministic tags
        self.db.add_tag(e_id, "screen_rec", confidence=10, origin="os_deterministic")
        self.db.add_tag(e_id, "raw", confidence=10, origin="os_deterministic")

        # Add ambiguous tag with low confidence (needs enrichment)
        self.db.add_tag(e_id, "project_unknown", confidence=4, origin="os_deterministic")

        tags = self.db.get_entity_tags(e_id)
        self.assertEqual(len(tags), 3)
        tag_dict = {t["tag_name"]: t["confidence"] for t in tags}
        self.assertEqual(tag_dict["#screen_rec"], 10)
        self.assertEqual(tag_dict["#project_unknown"], 4)

        # Assert low confidence queue identifies e_id
        low_conf = self.db.get_low_confidence_entities(threshold=7)
        self.assertIn(e_id, low_conf)

    def test_derivation_lineage_dag(self):
        # Register raw blob and entity
        raw_hash = "raw_hash_00000000000000000000000000000000000000000000000000000001"
        self.db.register_blob(raw_hash, 20000000, "video/mp4")
        raw_entity_id = self.db.create_entity(raw_hash, "raw_tutorial.mp4")

        # Register clean blob (derived by FORGE)
        clean_hash = "clean_hash_00000000000000000000000000000000000000000000000000002"
        self.db.register_blob(clean_hash, 12000000, "video/mp4")
        clean_entity_id = self.db.create_entity(clean_hash, "clean_tutorial.mp4")

        # Record derivation
        d_id = self.db.record_derivation(
            parent_entity_id=raw_entity_id,
            child_entity_id=clean_entity_id,
            tool_signature="forge_silence_cut_v1",
            tool_params={"db_gate": -30, "lead_in_ms": 180}
        )
        self.assertTrue(bool(d_id))

        # Query derivations for child
        clean_tree = self.db.get_derivations(clean_entity_id)
        self.assertEqual(len(clean_tree["parents"]), 1)
        self.assertEqual(clean_tree["parents"][0]["parent_entity_id"], raw_entity_id)
        self.assertEqual(clean_tree["parents"][0]["tool_signature"], "forge_silence_cut_v1")

        # Query derivations for parent
        raw_tree = self.db.get_derivations(raw_entity_id)
        self.assertEqual(len(raw_tree["children"]), 1)
        self.assertEqual(raw_tree["children"][0]["child_entity_id"], clean_entity_id)

    def test_knowledge_triples_and_graph(self):
        # Insert semantic triples linking people, places, and events
        t1 = self.db.add_triple("Hemanth", "attended", "Birthday Party")
        t2 = self.db.add_triple("John", "attended", "Birthday Party")
        t3 = self.db.add_triple("John", "is_friend_with", "Hemanth")
        t4 = self.db.add_triple("John", "studies_at", "College CS")
        t5 = self.db.add_triple("Hemanth", "studies_at", "College CS")

        self.assertTrue(bool(t1))
        self.assertTrue(bool(t2))

        # Query triples by subject
        john_triples = self.db.get_triples(subject="John")
        self.assertEqual(len(john_triples), 3)

        # Query triples by predicate
        attended_triples = self.db.get_triples(predicate="attended")
        self.assertEqual(len(attended_triples), 2)

        # Query triples by object
        college_triples = self.db.get_triples(object_val="College CS")
        self.assertEqual(len(college_triples), 2)

        # Query connected 2D graph payload for John
        graph = self.db.get_connected_graph("John")
        self.assertEqual(graph["root"], "John")
        node_ids = [n["id"] for n in graph["nodes"]]
        self.assertIn("John", node_ids)
        self.assertIn("Birthday Party", node_ids)
        self.assertIn("Hemanth", node_ids)
        self.assertIn("College CS", node_ids)
        self.assertEqual(len(graph["edges"]), 3)

        # Delete a triple
        self.assertTrue(self.db.delete_triple(t2))
        self.assertEqual(len(self.db.get_triples(predicate="attended")), 1)


if __name__ == "__main__":
    unittest.main()
