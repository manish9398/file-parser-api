import os
import math
import csv
import uuid
import enum
import shutil
import asyncio
from typing import Any, List, Optional
from datetime import datetime

# --- FastAPI and Pydantic ---
from fastapi import FastAPI, UploadFile, File as Upload, BackgroundTasks, Depends, HTTPException, status
from fastapi.responses import StreamingResponse, JSONResponse
from pydantic import BaseModel
from pydantic.fields import Field

# --- SQLAlchemy ---
from sqlalchemy import create_engine, Column, String, Integer, Enum, Text, JSON, ForeignKey, DateTime
from sqlalchemy.orm import sessionmaker, declarative_base, relationship, Session
from sqlalchemy.sql import func

# Add CORS Imports
from fastapi.middleware.cors import CORSMiddleware


# --- Project Structure in a Single File ---

# app/db.py
SQLALCHEMY_DATABASE_URL = "sqlite:///./app.db"
# Use check_same_thread=False for SQLite with FastAPI due to shared thread behavior
engine = create_engine(SQLALCHEMY_DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# app/utils.py (simple helpers)
def get_db():
    """Dependency to get a database session."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# app/models.py
class FileStatus(str, enum.Enum):
    """Defines the possible states for a file."""
    uploading = "uploading"
    processing = "processing"
    ready = "ready"
    failed = "failed"

class File(Base):
    """Database model for a file record."""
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
    """Database model for a single parsed row from a file."""
    __tablename__ = "rows"
    id = Column(Integer, primary_key=True, autoincrement=True)
    file_id = Column(String, ForeignKey("files.id", ondelete="CASCADE"), index=True)
    data = Column(JSON, nullable=False)
    file = relationship("File", back_populates="rows")

# Create the database tables
Base.metadata.create_all(bind=engine)

# app/schemas.py
class FileMeta(BaseModel):
    """Pydantic model for file metadata."""
    id: str
    filename: str
    status: FileStatus
    progress: int
    size_bytes: Optional[int] = Field(default=None)
    class Config:
        from_attributes = True

class ProgressOut(BaseModel):
    """Pydantic model for progress updates."""
    file_id: str
    status: FileStatus
    progress: int

class RowOut(BaseModel):
    """Pydantic model for a parsed row."""
    id: int
    data: Any
    class Config:
        from_attributes = True

# app/storage.py
UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

def file_path(file_id: str, filename: str) -> str:
    """Generates a safe path for a file."""
    safe = filename.replace("/", "_")
    return os.path.join(UPLOAD_DIR, f"{file_id}__{safe}")

def remove_file(path: str):
    """Removes a file from the filesystem safely."""
    try:
        os.remove(path)
    except FileNotFoundError:
        pass

# app/parser.py
def parse_csv_in_background(db: Session, file_id: str):
    """
    Parses a CSV file in the background, updating progress in the database.
    This is designed to be memory-safe and efficient for large files.
    """
    file: File = db.query(File).filter(File.id == file_id).first()
    if not file:
        return # File was deleted before parsing could start

    try:
        file.status = FileStatus.processing
        file.progress = 0
        db.commit()
        db.refresh(file)

        total_lines = 0
        # Pass 1: Count lines without loading the whole file into memory
        with open(file.path, "r", newline="", encoding="utf-8") as f:
            for _ in f:
                total_lines += 1
        
        if total_lines == 0:
            file.status = FileStatus.ready
            file.progress = 100
            db.commit()
            return

        # Pass 2: Parse and insert in batches
        inserted_rows = 0
        with open(file.path, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            batch = []
            for row in reader:
                batch.append(Row(file_id=file.id, data=row))
                if len(batch) >= 500: # Batch size for bulk inserts
                    db.bulk_save_objects(batch)
                    db.commit()
                    inserted_rows += len(batch)
                    batch.clear()
                    file.progress = min(99, int((inserted_rows / total_lines) * 100))
                    db.commit()
            if batch: # Save any remaining rows in the last batch
                db.bulk_save_objects(batch)
                db.commit()
                inserted_rows += len(batch)

        file.status = FileStatus.ready
        file.progress = 100
        db.commit()

    except Exception as e:
        file.status = FileStatus.failed
        file.error = str(e)
        db.commit()
        # Clean up the file if parsing failed
        remove_file(file.path)

# app/main.py
app = FastAPI(title="File Parser CRUD API with Progress")

# Add the CORS middleware here
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], # In a real app, specify allowed origins
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.post("/files", response_model=FileMeta, status_code=status.HTTP_201_CREATED)
async def upload_file(
    background_tasks: BackgroundTasks,
    upload: UploadFile = Upload(...),
    db: Session = Depends(get_db)
):
    """Upload a file, stream to disk, and start a background parsing task."""
    # Create DB record in the 'uploading' state
    f = File(filename=upload.filename, path="", status=FileStatus.uploading, progress=0)
    db.add(f)
    db.commit()
    db.refresh(f)

    # Prepare and store the file path
    path = file_path(f.id, upload.filename)
    f.path = path
    db.commit()
    
    # Stream the file content to disk in chunks to handle large files
    total_bytes_written = 0
    try:
        with open(path, "wb") as out:
            while True:
                chunk = await upload.read(1024 * 1024)  # Read 1MB chunks
                if not chunk:
                    break
                out.write(chunk)
                total_bytes_written += len(chunk)
                # Update progress based on total uploaded bytes vs. a client-provided size
                if upload.size is not None:
                    f.progress = min(99, int((total_bytes_written / upload.size) * 100))
                    db.commit()
    except Exception as e:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to upload file: {e}"
        )

    f.size_bytes = total_bytes_written
    # Set initial progress to 0 before parsing starts if upload.size was not available
    if upload.size is None:
        f.progress = 0
    f.status = FileStatus.processing
    db.commit()
    db.refresh(f)
    
    # Add the parsing task to the background
    background_tasks.add_task(parse_csv_in_background, db=SessionLocal(), file_id=f.id)
    return FileMeta.model_validate(f)

@app.get("/files/{file_id}/progress", response_model=ProgressOut)
def get_progress(file_id: str, db: Session = Depends(get_db)):
    """Retrieve the current upload and parsing progress for a file."""
    f = db.query(File).filter(File.id == file_id).first()
    if not f:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="File not found")
    return ProgressOut(file_id=f.id, status=f.status, progress=f.progress)

@app.get("/files/{file_id}")
def get_parsed_content(file_id: str, offset: int = 0, limit: int = 100, db: Session = Depends(get_db)):
    """Retrieve the parsed content of a file, with optional pagination."""
    f = db.query(File).filter(File.id == file_id).first()
    if not f:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="File not found")
    
    if f.status != FileStatus.ready:
        return JSONResponse(
            {"message": "File upload or processing in progress. Please try again later."},
            status_code=status.HTTP_202_ACCEPTED # Using 202 to indicate processing
        )
    
    rows = db.query(Row).filter(Row.file_id == file_id).offset(offset).limit(limit).all()
    
    return {
        "file": FileMeta.model_validate(f),
        "rows": [RowOut.model_validate(r) for r in rows]
    }

@app.get("/files", response_model=List[FileMeta])
def list_files(db: Session = Depends(get_db)):
    """List all uploaded files with their metadata."""
    return [FileMeta.model_validate(f) for f in db.query(File).order_by(File.created_at.desc()).all()]

@app.delete("/files/{file_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_file(file_id: str, db: Session = Depends(get_db)):
    """Delete a file and all its associated data from the database and disk."""
    f = db.query(File).filter(File.id == file_id).first()
    if not f:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="File not found")
    
    path_to_delete = f.path
    db.delete(f)
    db.commit()
    if path_to_delete:
        remove_file(path_to_delete)
    
    return {} # 204 No Content response

# --- Bonus: SSE for realtime progress ---
@app.get("/files/{file_id}/events")
def progress_events(file_id: str, db: Session = Depends(get_db)):
    """
    Streams Server-Sent Events (SSE) for real-time progress updates.
    This endpoint will yield data whenever a file's progress or status changes.
    """
    def event_generator():
        last_progress_value = -1
        last_status_value = ""
        while True:
            file_record = db.query(File).filter(File.id == file_id).first()
            if not file_record:
                yield f'event: end\ndata: {{"file_id":"{file_id}","status":"deleted","progress":100}}\n\n'
                break

            current_progress = file_record.progress
            current_status = file_record.status.value

            if current_progress != last_progress_value or current_status != last_status_value:
                payload = {
                    "file_id": file_record.id,
                    "status": current_status,
                    "progress": current_progress
                }
                yield f'event: progress\ndata: {{"file_id":"{file_record.id}","status":"{file_record.status.value}","progress":{file_record.progress}}}\n\n'
                last_progress_value = current_progress
                last_status_value = current_status

            if file_record.status in (FileStatus.ready, FileStatus.failed):
                yield f'event: end\ndata: {{"file_id":"{file_id}","status":"{file_record.status.value}","progress":100}}\n\n'
                break
            
            # Use asyncio.sleep to prevent a high-frequency tight loop
            time_to_sleep = 0.5  # Check for updates every 500ms
            time_slept = 0
            while time_slept < time_to_sleep:
                asyncio.sleep(0.01)
                time_slept += 0.01

    return StreamingResponse(event_generator(), media_type="text/event-stream")

