"""
TAIGA / MOSS — Content-Addressable Storage (CAS) Engine
Inspired by Git loose objects and Restic crash-proof atomic writes.
Zero external dependencies (pure Python standard library).
"""

import os
import hashlib
import shutil
import tempfile
from pathlib import Path
from typing import Tuple, Optional, BinaryIO

BUFFER_SIZE = 64 * 1024  # 64 KB streaming buffer for memory efficiency


class CASEngine:
    """
    Content-Addressable Storage Engine.
    All physical assets are indexed strictly by their SHA-256 cryptographic hash.
    Directory Structure:
      {root_dir}/objects/{hash[:2]}/{hash[2:]}
      {root_dir}/tmp/
    """

    def __init__(self, root_dir: Path | str):
        self.root_dir = Path(root_dir).resolve()
        self.objects_dir = self.root_dir / "objects"
        self.tmp_dir = self.root_dir / "tmp"
        
        self.objects_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)

    def _get_blob_path(self, sha256_hash: str) -> Path:
        """Derives the 2-tier sharded filesystem path for a hash."""
        prefix = sha256_hash[:2]
        rest = sha256_hash[2:]
        return self.objects_dir / prefix / rest

    def exists(self, sha256_hash: str) -> bool:
        """Checks if a blob already exists in the object store."""
        blob_path = self._get_blob_path(sha256_hash)
        return blob_path.is_file()

    def get_path(self, sha256_hash: str) -> Optional[Path]:
        """Returns the physical Path of a blob if it exists, else None."""
        blob_path = self._get_blob_path(sha256_hash)
        return blob_path if blob_path.is_file() else None

    def store_bytes(self, data: bytes) -> Tuple[str, Path, bool]:
        """
        Stores raw bytes in CAS.
        Returns: (sha256_hash, final_path, is_new)
        """
        sha256_hash = hashlib.sha256(data).hexdigest()
        dest_path = self._get_blob_path(sha256_hash)

        if dest_path.is_file():
            # Zero-duplicate invariant: already exists, skip physical write
            return sha256_hash, dest_path, False

        # Atomic write: write to tmp first, then atomic rename
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=self.tmp_dir, delete=False) as tmp_file:
            tmp_file.write(data)
            tmp_path = Path(tmp_file.name)

        # Atomic replace replaces destination atomically on Windows & POSIX
        os.replace(tmp_path, dest_path)
        return sha256_hash, dest_path, True

    def store_file(self, source_path: Path | str) -> Tuple[str, Path, bool]:
        """
        Streams an existing file into CAS with 64KB buffers.
        Does not load large videos into RAM.
        Returns: (sha256_hash, final_path, is_new)
        """
        source = Path(source_path).resolve()
        if not source.is_file():
            raise FileNotFoundError(f"Source file does not exist: {source}")

        hasher = hashlib.sha256()

        # Phase 1: Compute hash via streaming without memory bloat
        with open(source, "rb") as f_in:
            while chunk := f_in.read(BUFFER_SIZE):
                hasher.update(chunk)

        sha256_hash = hasher.hexdigest()
        dest_path = self._get_blob_path(sha256_hash)

        if dest_path.is_file():
            # 100% deduplication: exact content already in CAS
            return sha256_hash, dest_path, False

        dest_path.parent.mkdir(parents=True, exist_ok=True)

        # Phase 2: Atomic streaming copy to temp file, then rename
        with tempfile.NamedTemporaryFile(dir=self.tmp_dir, delete=False) as tmp_file:
            with open(source, "rb") as f_in:
                shutil.copyfileobj(f_in, tmp_file, length=BUFFER_SIZE)
            tmp_path = Path(tmp_file.name)

        os.replace(tmp_path, dest_path)
        return sha256_hash, dest_path, True

    def read_bytes(self, sha256_hash: str) -> bytes:
        """Reads and returns the complete binary payload of a blob."""
        path = self.get_path(sha256_hash)
        if not path:
            raise KeyError(f"Blob does not exist in CAS: {sha256_hash}")
        return path.read_bytes()

    def open_stream(self, sha256_hash: str) -> BinaryIO:
        """Opens a binary read stream for a blob."""
        path = self.get_path(sha256_hash)
        if not path:
            raise KeyError(f"Blob does not exist in CAS: {sha256_hash}")
        return open(path, "rb")

    def get_size(self, sha256_hash: str) -> int:
        """Returns byte size of a blob."""
        path = self.get_path(sha256_hash)
        if not path:
            raise KeyError(f"Blob does not exist in CAS: {sha256_hash}")
        return path.stat().st_size

    def delete_blob(self, sha256_hash: str) -> int:
        """Physically removes an unreferenced CAS blob and returns reclaimed bytes."""
        path = self.get_path(sha256_hash)
        if not path:
            return 0
        size = path.stat().st_size
        try:
            path.unlink()
            if path.parent.is_dir() and not any(path.parent.iterdir()):
                path.parent.rmdir()
        except OSError:
            return 0
        return size
