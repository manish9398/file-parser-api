import uuid, enum
from sqlalchemy import Column, String, Integer, Enum, Text, JSON, ForeignKey, DateTime
from sqlalchemy.sql import func
from sqlalchemy.orm import relationship
from .db import Base

class FileStatus(str, enum.Enum):
    uploading = "uploading"
    processing = "processing"
    ready = "ready"
    failed = "failed"

class File(Base):
    __tablename__ = "files"
    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    filename = Column(String, nullable=False)
    path = Column(String, nullable=False)
    size_bytes = Column(Integer)
    status = Column(Enum(FileStatus), default=FileStatus.uploading, nullable=False)
    progress = Column(Integer, default=0, nullable=False)
    error = Column(Text)
    created_at = Column(DateTime, server_default=func.now())
    updated_at = Column(DateTime, server_default=func.now(), onupdate=func.now())
    rows = relationship("Row", cascade="all, delete-orphan", back_populates="file")

class Row(Base):
    __tablename__ = "rows"
    id = Column(Integer, primary_key=True, autoincrement=True)
    file_id = Column(String, ForeignKey("files.id", ondelete="CASCADE"), index=True)
    data = Column(JSON, nullable=False)
    file = relationship("File", back_populates="rows")
