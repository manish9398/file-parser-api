import csv, os
from sqlalchemy.orm import Session
from .models import File, Row, FileStatus

def parse_csv_in_background(db: Session, file_id: str):
    file: File = db.query(File).filter(File.id==file_id).first()
    if not file: return
    try:
        file.status = FileStatus.processing
        file.progress = 0
        db.commit(); db.refresh(file)

        total_lines = 0
        # Pass 1: count lines safely without loading to memory
        with open(file.path, "r", newline="", encoding="utf-8") as f:
            for _ in f: total_lines += 1
        if total_lines == 0:
            file.status = FileStatus.ready
            file.progress = 100
            db.commit()
            return

        # Pass 2: parse
        inserted = 0
        with open(file.path, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            batch = []
            for row in reader:
                batch.append(Row(file_id=file.id, data=row))
                if len(batch) >= 500:
                    db.bulk_save_objects(batch)
                    db.commit()
                    inserted += len(batch)
                    batch.clear()
                    file.progress = min(99, int(inserted / max(1, total_lines) * 100))
                    db.commit()
            if batch:
                db.bulk_save_objects(batch)
                db.commit()
                inserted += len(batch)

        file.status = FileStatus.ready
        file.progress = 100
        db.commit()
    except Exception as e:
        file.status = FileStatus.failed
        file.error = str(e)
        db.commit()
