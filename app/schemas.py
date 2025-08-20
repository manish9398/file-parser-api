from pydantic import BaseModel
from typing import Any, List, Optional
from .models import FileStatus

class FileMeta(BaseModel):
    id: str
    filename: str
    status: FileStatus
    progress: int
    size_bytes: Optional[int] = None
    class Config: from_attributes = True

class ProgressOut(BaseModel):
    file_id: str
    status: FileStatus
    progress: int

class RowOut(BaseModel):
    id: int
    data: Any
    class Config: from_attributes = True
