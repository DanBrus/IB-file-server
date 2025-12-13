from typing import List

from pydantic import BaseModel


class UploadResponse(BaseModel):
    id: str
    url: str


class ClearUnusedRequest(BaseModel):
    keep_ids: List[str]


class ClearUnusedResponse(BaseModel):
    removed: int
