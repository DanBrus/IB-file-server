from typing import List, Optional

from pydantic import BaseModel


class UploadResponse(BaseModel):
    id: str
    url: str


class FileMetadata(BaseModel):
    author: Optional[str] = None


class MetadataBatchRequest(BaseModel):
    ids: List[str]


class ClearUnusedRequest(BaseModel):
    keep_ids: List[str]


class ClearUnusedResponse(BaseModel):
    removed: int
