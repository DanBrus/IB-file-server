from __future__ import annotations

import os
from pathlib import Path
from typing import AsyncIterator, Optional

from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, Response
from fastapi.middleware.cors import CORSMiddleware

from file_storage_service import FileStorageConfig, FileStorageService
from file_server_models import (
    UploadResponse,
    ClearUnusedRequest,
    ClearUnusedResponse,
)

app = FastAPI(title="FileServer", version="0.1")

origins = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

ENV_STORAGE_DIR = "FILESERVER_STORAGE_DIR"


def _get_storage_dir() -> Path:
    v = os.environ.get(ENV_STORAGE_DIR, "").strip()
    if not v:
        raise RuntimeError(f"{ENV_STORAGE_DIR} is not set")
    p = Path(v).expanduser().resolve()
    p.mkdir(parents=True, exist_ok=True)
    return p


async def _uploadfile_chunks(
    upload: UploadFile, chunk_size: int = 1024 * 1024
) -> AsyncIterator[bytes]:
    while True:
        b = await upload.read(chunk_size)
        if not b:
            break
        yield b




@app.on_event("startup")
def _startup() -> None:
    storage_dir = _get_storage_dir()
    app.state.storage = FileStorageService(
        FileStorageConfig(storage_dir=storage_dir)
    )


@app.post("/res", response_model=UploadResponse)
async def upload_file(file: UploadFile = File(...)):
    svc: FileStorageService = app.state.storage

    suffix = Path(file.filename or "").suffix or None
    try:
        file_id = await svc.save(_uploadfile_chunks(file), suffix=suffix)
    finally:
        await file.close()

    return UploadResponse(id=file_id, url=f"/res/{file_id}")


@app.get("/res/{file_id}")
def get_file(file_id: str, request: Request):
    svc: FileStorageService = app.state.storage

    loaded = svc.load(file_id, immutable=True)
    if loaded is None:
        raise HTTPException(status_code=404)

    inm: Optional[str] = request.headers.get("if-none-match")
    if inm == loaded.etag:
        return Response(
            status_code=304,
            headers={
                "ETag": loaded.etag,
                "Cache-Control": loaded.cache_control,
            },
        )

    return FileResponse(
        path=str(loaded.file_path),
        media_type=loaded.media_type,
        headers={
            "ETag": loaded.etag,
            "Cache-Control": loaded.cache_control,
        },
    )


@app.post("/res/clear-unused", response_model=ClearUnusedResponse)
def clear_unused(req: ClearUnusedRequest):
    svc: FileStorageService = app.state.storage

    before = len(svc.snapshot())
    svc.clear_unused(req.keep_ids)
    after = len(svc.snapshot())

    return ClearUnusedResponse(removed=max(0, before - after))
