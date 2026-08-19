#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from pymongo import ASCENDING, MongoClient, UpdateOne


ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "database" / "data"


def load_operations(path: Path, key_field: str):
    operations = []
    with path.open(encoding="utf-8") as stream:
        for line_number, line in enumerate(stream, 1):
            if not line.strip():
                continue
            doc = json.loads(line)
            doc.pop("_id", None)
            key = doc.get(key_field)
            if not isinstance(key, str) or not key:
                raise ValueError(f"{path}:{line_number}: missing {key_field}")
            operations.append(UpdateOne({key_field: key}, {"$set": doc}, upsert=True))
    return operations


def apply_batches(collection, operations, batch_size: int = 500) -> None:
    for start in range(0, len(operations), batch_size):
        collection.bulk_write(operations[start:start + batch_size], ordered=False)


def main() -> int:
    parser = argparse.ArgumentParser(description="Initialize license rules in an existing MongoDB.")
    parser.add_argument("--mongo-url", default=os.getenv("MONGODB_URL", ""))
    parser.add_argument("--database", default=os.getenv("MONGODB_DB", "sca"))
    parser.add_argument("--yes", action="store_true", help="perform idempotent upserts")
    args = parser.parse_args()
    if not args.mongo_url or "CHANGE_ME" in args.mongo_url:
        parser.error("set MONGODB_URL or pass --mongo-url")
    if not args.yes:
        parser.error("this command writes rule data; add --yes after checking the target database")

    client = MongoClient(args.mongo_url, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    db = client[args.database]
    info_ops = load_operations(DATA_DIR / "license_info.json", "key")
    term_ops = load_operations(DATA_DIR / "license_term.json", "license_key")
    apply_batches(db.license_info, info_ops)
    apply_batches(db.license_term, term_ops)

    db.license_info.create_index([("key", ASCENDING)], unique=True)
    db.license_term.create_index([("license_key", ASCENDING)])
    db.license_api_tasks.create_index([("task_id", ASCENDING)], unique=True)
    db.license_api_tasks.create_index([("repo_url", ASCENDING)])
    db.license_api_tasks.create_index([("updated_at", ASCENDING)])
    db.license_api_repo_latest.create_index([("repo_url", ASCENDING)], unique=True)
    db.license_api_repo_latest.create_index([("repo_name", ASCENDING)])
    db.license_api_repo_latest.create_index([("timestamp", ASCENDING)])
    print(f"database={args.database}")
    print(f"license_info={db.license_info.count_documents({})}")
    print(f"license_term={db.license_term.count_documents({})}")
    print("initialization completed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
