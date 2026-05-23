# file_storage_service.py
from __future__ import annotations

import asyncio
import hashlib
import json
import mimetypes
import os
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Dict, Iterable, Optional, Set


@dataclass(frozen=True)
class FileStorageConfig:
    storage_dir: Path
    index_filename: str = "pathes.json"
    metadata_filename: str = "metadata.json"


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
        self._metadata_path = self._cfg.storage_dir / self._cfg.metadata_filename
        self._id_to_path: Dict[str, str] = {}
        self._id_to_metadata: Dict[str, Optional[Dict[str, Any]]] = {}

        # async-safety
        self._kv_lock = threading.RLock()
        self._hash_locks_guard = asyncio.Lock()
        self._hash_locks: Dict[str, asyncio.Lock] = {}

        self._load()

    # ----------------------------
    # Persistence
    # ----------------------------
    @staticmethod
    def _load_json_object(path: Path) -> Dict[str, Any]:
        if not path.exists():
            return {}

        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise RuntimeError(f"Invalid index file: {path} (expected JSON object)")
        return data

    @staticmethod
    def _normalize_metadata_value(value: Any) -> Optional[Dict[str, Any]]:
        if value is None:
            return None
        if not isinstance(value, dict):
            return None

        author = value.get("author")
        if not isinstance(author, str):
            return None

        normalized_author = author.strip()
        if not normalized_author:
            return None

        return {"author": normalized_author}

    @staticmethod
    def _copy_metadata_value(value: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        return dict(value) if isinstance(value, dict) else None

    def _load(self) -> None:
        paths_raw = self._load_json_object(self._index_path)
        metadata_raw = self._load_json_object(self._metadata_path)

        id_to_path: Dict[str, str] = {}
        for k, v in paths_raw.items():
            if isinstance(k, str) and isinstance(v, str):
                id_to_path[k] = v
        self._id_to_path = id_to_path

        id_to_metadata: Dict[str, Optional[Dict[str, Any]]] = {}
        for k, v in metadata_raw.items():
            if not isinstance(k, str) or k not in self._id_to_path:
                continue
            id_to_metadata[k] = self._normalize_metadata_value(v)

        for id_ in self._id_to_path:
            id_to_metadata.setdefault(id_, None)
        self._id_to_metadata = id_to_metadata

    def _dump_json_object(self, path: Path, payload: Dict[str, Any]) -> None:
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(path)

    def _dump_paths(self) -> None:
        self._dump_json_object(self._index_path, self._id_to_path)

    def _dump_metadata(self) -> None:
        self._dump_json_object(self._metadata_path, self._id_to_metadata)

    def _dump_all(self) -> None:
        self._dump_paths()
        self._dump_metadata()

    # ----------------------------
    # KV API
    # ----------------------------
    def has_id(self, id_: str) -> bool:
        return id_ in self._id_to_path

    def get_path(self, id_: str) -> Optional[str]:
        return self._id_to_path.get(id_)

    def upsert(self, id_: str, path: str) -> None:
        with self._kv_lock:
            self._id_to_path[id_] = path
            self._id_to_metadata.setdefault(id_, None)
            self._dump_all()

    def remove(self, id_: str) -> bool:
        with self._kv_lock:
            if id_ in self._id_to_path:
                self._id_to_path.pop(id_)
                self._id_to_metadata.pop(id_, None)
                self._dump_all()
                return True
            return False

    def snapshot(self) -> Dict[str, str]:
        return dict(self._id_to_path)

    def get_metadata(self, id_: str) -> Optional[Dict[str, Any]]:
        if id_ not in self._id_to_path:
            return None
        return self._copy_metadata_value(self._id_to_metadata.get(id_))

    def get_metadata_batch(self, ids: Iterable[str]) -> Dict[str, Optional[Dict[str, Any]]]:
        return {
            id_: self._copy_metadata_value(self._id_to_metadata.get(id_))
            if id_ in self._id_to_path
            else None
            for id_ in ids
        }

    def set_metadata(self, id_: str, metadata: Optional[Dict[str, Any]]) -> bool:
        if id_ not in self._id_to_path:
            return False

        normalized_metadata = self._normalize_metadata_value(metadata)
        with self._kv_lock:
            self._id_to_metadata[id_] = normalized_metadata
            self._dump_metadata()
        return True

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
            with self._kv_lock:
                self._id_to_path[sha] = final_name
                self._id_to_metadata.setdefault(sha, None)
                self._dump_all()

        return sha
    
    def clear_unused(self, keep_ids: Iterable[str]) -> None:
        """
        Deletes files, KV entries and metadata for ids that are NOT in keep_ids.
        """
        keep: Set[str] = set(keep_ids)

        with self._kv_lock:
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
                self._id_to_metadata.pop(id_, None)

            self._dump_all()
    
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
