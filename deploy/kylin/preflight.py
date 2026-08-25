#!/usr/bin/env python3
from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
import tempfile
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

    scan_env = os.environ.copy()
    with tempfile.TemporaryDirectory(prefix="preflight-", dir=scan_env["SCANCODE_TEMP"]) as temp_dir:
        temp_path = Path(temp_dir)
        scan_input = temp_path / "input"
        scan_input.mkdir()
        (scan_input / "LICENSE").write_text("MIT License\n", encoding="utf-8")
        scan_output = temp_path / "result.json"
        proc = subprocess.run(
            [scancode, "--license", "--json-pp", str(scan_output), str(scan_input)],
            text=True,
            capture_output=True,
            timeout=180,
            env=scan_env,
        )
        if proc.returncode != 0 or not scan_output.is_file():
            fail((proc.stderr or proc.stdout or "ScanCode license scan failed").strip())
    print("[ OK ] ScanCode license scan and index access")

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
