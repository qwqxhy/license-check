#!/usr/bin/env python3
from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

from pymongo import MongoClient


def fail(message: str) -> None:
    print(f"[FAIL] {message}")
    raise SystemExit(1)


def main() -> int:
    print(f"[ OK ] OS: {platform.platform()}")
    print(f"[ OK ] Python: {platform.python_version()} ({platform.machine()})")
    if not ((3, 10) <= sys.version_info[:2] <= (3, 12)):
        fail("Python 3.10-3.12 is required")

    local_scancode = Path(sys.executable).with_name("scancode")
    scancode = str(local_scancode) if local_scancode.is_file() else shutil.which("scancode")
    if not scancode:
        fail("scancode command not found in the active virtual environment")
    proc = subprocess.run([scancode, "--version"], text=True, capture_output=True, timeout=30)
    if proc.returncode != 0:
        fail((proc.stderr or proc.stdout or "scancode --version failed").strip())
    print(f"[ OK ] ScanCode: {(proc.stdout or proc.stderr).strip()}")

    for key in ("LICENSE_API_WORK_DIR", "SCANCODE_CACHE", "SCANCODE_TEMP"):
        raw = os.getenv(key, "").strip()
        if not raw:
            fail(f"{key} is not configured")
        path = Path(raw)
        path.mkdir(parents=True, exist_ok=True)
        marker = path / ".write-test"
        marker.write_text("ok", encoding="utf-8")
        marker.unlink()
        print(f"[ OK ] writable: {key}={path}")

    mongo_url = os.getenv("MONGODB_URL", "").strip()
    if not mongo_url or "CHANGE_ME" in mongo_url:
        fail("MONGODB_URL is missing or still contains CHANGE_ME")
    client = MongoClient(mongo_url, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000)
    client.admin.command("ping")
    db_name = os.getenv("MONGODB_DB", "sca")
    db = client[db_name]
    print(f"[ OK ] MongoDB: {client.server_info().get('version', 'unknown')} / database={db_name}")
    print(f"[ OK ] license_info={db.license_info.count_documents({})}, license_term={db.license_term.count_documents({})}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
