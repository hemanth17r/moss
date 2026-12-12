"""
Unit tests for MOSS Content-Addressable Storage (CAS) Engine.
Executes in milliseconds using temporary directories.
"""

import unittest
import tempfile
import shutil
import hashlib
from pathlib import Path
from moss.cas import CASEngine


class TestCASEngine(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.cas = CASEngine(self.test_dir)

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_store_and_read_bytes(self):
        payload = b"Hello, TAIGA and MOSS Sovereign Edge!"
        expected_hash = hashlib.sha256(payload).hexdigest()

        h, path, is_new = self.cas.store_bytes(payload)
        self.assertEqual(h, expected_hash)
        self.assertTrue(is_new)
        self.assertTrue(path.is_file())
        self.assertEqual(path.name, expected_hash[2:])
        self.assertEqual(path.parent.name, expected_hash[:2])

        # Verify read back
        self.assertEqual(self.cas.read_bytes(h), payload)

    def test_deduplication_invariant(self):
        payload = b"Exact identical 1080p frame buffer or code snippet"
        h1, path1, is_new1 = self.cas.store_bytes(payload)
        self.assertTrue(is_new1)

        # Store identical payload again
        h2, path2, is_new2 = self.cas.store_bytes(payload)
        self.assertEqual(h1, h2)
        self.assertEqual(path1, path2)
        self.assertFalse(is_new2)  # Zero-duplicate invariant: skipped write

    def test_store_file_streaming(self):
        # Create a dummy source file
        src_path = Path(self.test_dir) / "source_video.mp4"
        sample_data = b"MOCK_MP4_HEADER" + (b"\x00" * 1024 * 100)  # 100 KB
        src_path.write_bytes(sample_data)

        h, path, is_new = self.cas.store_file(src_path)
        self.assertTrue(is_new)
        self.assertTrue(self.cas.exists(h))
        self.assertEqual(self.cas.get_size(h), len(sample_data))

        # Test duplicate file with different name
        src_path_copy = Path(self.test_dir) / "renamed_copy.mp4"
        src_path_copy.write_bytes(sample_data)

        h_copy, path_copy, is_new_copy = self.cas.store_file(src_path_copy)
        self.assertEqual(h, h_copy)
        self.assertFalse(is_new_copy)


if __name__ == "__main__":
    unittest.main()
