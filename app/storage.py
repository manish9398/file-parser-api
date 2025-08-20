import os
from typing import BinaryIO

UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

def file_path(file_id: str, filename: str) -> str:
    safe = filename.replace("/", "_")
    return os.path.join(UPLOAD_DIR, f"{file_id}__{safe}")

def remove_file(path: str):
    try: os.remove(path)
    except FileNotFoundError: pass
