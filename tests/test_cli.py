import json
import os
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from moss.cli import main


class TestMossCLI(unittest.TestCase):
    def _run(self, root: str, *args: str) -> tuple[int, str]:
        buf = StringIO()
        with patch("sys.stdout", buf):
            code = main(["--root", root, "--json", *args])
        return code, buf.getvalue()

    def test_note_find_fact_profile_and_export(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            code, out = self._run(tmp, "note", "SQLite WAL + SHA-256 CAS", "--title", "Arch.md", "--tag", "design")
            self.assertEqual(code, 0)
            note_res = json.loads(out)
            eid = note_res["entity_id"]

            code, out = self._run(tmp, "find", "WAL", "--tag", "design")
            self.assertEqual(code, 0)
            find_res = json.loads(out)
            self.assertEqual(find_res["count"], 1)
            self.assertEqual(find_res["entities"][0]["id"], eid)

            code, out = self._run(tmp, "fact", "set", "MOSS", "storage", "SQLite WAL", "--entity", eid[:8])
            self.assertEqual(code, 0)

            code, out = self._run(tmp, "profile", "MOSS", "--full")
            self.assertEqual(code, 0)
            prof = json.loads(out)
            self.assertEqual(prof["fact_count"], 1)
            self.assertEqual(prof["entity_count"], 1)

            export_path = os.path.join(tmp, "exported.md")
            code, _ = self._run(tmp, "export", eid[:8], export_path)
            self.assertEqual(code, 0)
            self.assertEqual(Path(export_path).read_text(encoding="utf-8"), "SQLite WAL + SHA-256 CAS")


if __name__ == "__main__":
    unittest.main()
