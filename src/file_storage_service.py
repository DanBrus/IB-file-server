# file_storage_service.py
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import uuid
import mimetypes
from dataclasses import dataclass
from pathlib import Path
from typing import AsyncIterator, Dict, Optional, Iterable, Set


@dataclass(frozen=True)
class FileStorageConfig:
    storage_dir: Path
    index_filename: str = "pathes.json"


@dataclass(frozen=True)
class LoadedFile:
    file_path: Path
    media_type: str
    etag: str
    cache_control: str
    content_length: int
    last_modified_epoch: int


class FileStorageService:
    """
    Pure service:
      - id -> path KV in memory, persisted to JSON.
      - save(): streams bytes, computes sha256, stores file under sha256 name.
      - async-safe inside one process/event-loop (locks + atomic rename).
    """

    def __init__(self, cfg: FileStorageConfig):
        self._cfg = cfg
        self._cfg.storage_dir.mkdir(parents=True, exist_ok=True)

        self._index_path = self._cfg.storage_dir / self._cfg.index_filename
        self._id_to_path: Dict[str, str] = {}

        # async-safety
        self._kv_lock = asyncio.Lock()
        self._hash_locks_guard = asyncio.Lock()
        self._hash_locks: Dict[str, asyncio.Lock] = {}

        self._load()

    # ----------------------------
    # Persistence
    # ----------------------------
    def _load(self) -> None:
        if not self._index_path.exists():
            self._id_to_path = {}
            return

        data = json.loads(self._index_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise RuntimeError(f"Invalid index file: {self._index_path} (expected JSON object)")

        id_to_path: Dict[str, str] = {}
        for k, v in data.items():
            if isinstance(k, str) and isinstance(v, str):
                id_to_path[k] = v
        self._id_to_path = id_to_path

    def _dump(self) -> None:
        tmp = self._index_path.with_suffix(self._index_path.suffix + ".tmp")
        tmp.write_text(
            json.dumps(self._id_to_path, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(self._index_path)

    # ----------------------------
    # KV API
    # ----------------------------
    def get_path(self, id_: str) -> Optional[str]:
        return self._id_to_path.get(id_)

    def upsert(self, id_: str, path: str) -> None:
        self._id_to_path[id_] = path
        self._dump()

    def remove(self, id_: str) -> bool:
        if id_ in self._id_to_path:
            self._id_to_path.pop(id_)
            self._dump()
            return True
        return False

    def snapshot(self) -> Dict[str, str]:
        return dict(self._id_to_path)

    # ----------------------------
    # Helpers
    # ----------------------------
    @staticmethod
    def _normalize_suffix(suffix: Optional[str]) -> str:
        if not suffix:
            return ""
        s = suffix.strip().lower()
        if not s:
            return ""
        if not s.startswith("."):
            s = "." + s
        if len(s) > 16:
            return ""
        if any(ch in s for ch in ("/", "\\", "\0")):
            return ""
        return s

    async def _get_hash_lock(self, sha256_hex: str) -> asyncio.Lock:
        async with self._hash_locks_guard:
            lock = self._hash_locks.get(sha256_hex)
            if lock is None:
                lock = asyncio.Lock()
                self._hash_locks[sha256_hex] = lock
            return lock

    # ----------------------------
    # Save (sha256-named)
    # ----------------------------
    async def save(
        self,
        chunks: AsyncIterator[bytes],
        *,
        suffix: Optional[str] = None,
    ) -> str:
        """
        Saves streamed bytes to storage as <sha256><suffix>.
        Returns id == sha256 hex (without suffix).

        Async-safe:
          - write to unique temp file
          - compute hash while writing
          - lock-per-hash, then atomic rename temp -> final (or discard if exists)
          - update KV + dump under KV lock
        """
        suffix = self._normalize_suffix(suffix)

        tmp_name = f".tmp-{uuid.uuid4().hex}"
        tmp_path = (self._cfg.storage_dir / tmp_name).resolve()

        h = hashlib.sha256()

        # Write temp file (sync IO; ok for now; can be swapped to aiofiles later)
        with open(tmp_path, "wb") as f:
            async for part in chunks:
                if not part:
                    continue
                h.update(part)
                f.write(part)

        sha = h.hexdigest()
        final_name = f"{sha}{suffix}"
        final_path = (self._cfg.storage_dir / final_name).resolve()

        # Prevent path escape (paranoia)
        root = self._cfg.storage_dir.resolve()
        try:
            final_path.relative_to(root)
            tmp_path.relative_to(root)
        except ValueError:
            try:
                os.remove(tmp_path)
            finally:
                raise RuntimeError("Resolved path escapes storage dir")

        # Dedup/commit under per-hash lock
        hash_lock = await self._get_hash_lock(sha)
        async with hash_lock:
            if final_path.exists():
                # already stored; discard temp
                try:
                    os.remove(tmp_path)
                except FileNotFoundError:
                    pass
            else:
                # atomic commit
                os.replace(tmp_path, final_path)

            # Update KV (id == sha256 hex)
            async with self._kv_lock:
                self._id_to_path[sha] = final_name
                self._dump()

        return sha
    
    def clear_unused(self, keep_ids: Iterable[str]) -> None:
        """
        Deletes files (and KV entries) for ids that are NOT in keep_ids.
        Not thread/async-safe by design (caller must serialize calls).
        """
        keep: Set[str] = set(keep_ids)

        to_delete = [id_ for id_ in self._id_to_path.keys() if id_ not in keep]

        for id_ in to_delete:
            rel = self._id_to_path.get(id_)
            if rel:
                file_path = (self._cfg.storage_dir / rel).resolve()
                try:
                    root = self._cfg.storage_dir.resolve()
                    file_path.relative_to(root)  # prevent deleting outside storage dir
                    if file_path.exists() and file_path.is_file():
                        file_path.unlink()
                except Exception:
                    # intentionally ignore: "best effort" cleanup
                    pass

            self._id_to_path.pop(id_, None)

        self._dump()
    
    def load(self, id_: str, *, immutable: bool = True) -> Optional[LoadedFile]:
        """
        Returns metadata needed to serve the file efficiently (streaming + caching).
        The API layer should stream from LoadedFile.file_path.

        immutable=True assumes ids never change (best practice):
          Cache-Control: public, max-age=31536000, immutable

        immutable=False if you might overwrite the same id:
          Cache-Control: public, max-age=0, must-revalidate
        """
        rel = self._id_to_path.get(id_)
        if rel is None:
            return None

        file_path = (self._cfg.storage_dir / rel).resolve()

        # Prevent escaping storage dir via ".." in rel
        storage_root = self._cfg.storage_dir.resolve()
        try:
            file_path.relative_to(storage_root)
        except ValueError:
            raise RuntimeError(f"Resolved path escapes storage dir: id={id_!r}, path={file_path}")

        if not file_path.exists() or not file_path.is_file():
            return None

        media_type = mimetypes.guess_type(str(file_path))[0] or "application/octet-stream"

        st = file_path.stat()
        size = int(st.st_size)
        mtime = int(st.st_mtime)

        # Cheap strong-enough validator for files on disk
        etag = f'"{mtime:x}-{size:x}"'

        cache_control = (
            "public, max-age=31536000, immutable"
            if immutable
            else "public, max-age=0, must-revalidate"
        )

        return LoadedFile(
            file_path=file_path,
            media_type=media_type,
            etag=etag,
            cache_control=cache_control,
            content_length=size,
            last_modified_epoch=mtime,
        )