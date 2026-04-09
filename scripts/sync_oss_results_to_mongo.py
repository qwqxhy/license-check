#!/usr/bin/env python3
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, Optional, Tuple
from urllib.parse import urlparse

import tomllib
from pymongo import MongoClient, UpdateOne


DEFAULT_CONFIG = "/home/huayuan/workspace/license-check/config/batch_scan.toml"
DEFAULT_LATEST_COLLECTION = "license_api_repo_latest"
DEFAULT_BATCH_SIZE = 200
DEFAULT_PROGRESS_STEP = 1000


def now_utc_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def merged_section(cfg: Dict[str, Any], lower: str, upper: str) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    out.update(cfg.get(lower, {}))
    out.update(cfg.get(upper, {}))
    return out


def with_scheme(endpoint: str) -> str:
    value = endpoint.strip()
    if not value:
        return value
    if value.startswith(("http://", "https://")):
        return value
    return f"https://{value}"


def resolve_oss_config(raw_oss_cfg: Dict[str, Any]) -> Dict[str, Any]:
    provider = str(raw_oss_cfg.get("provider", "")).lower()
    looks_like_aliyun = bool(
        raw_oss_cfg.get("access_key_id")
        or raw_oss_cfg.get("access_key_secret")
        or raw_oss_cfg.get("public_base_url")
    )
    if not provider:
        provider = "aliyun" if looks_like_aliyun else "s3"

    endpoint = os.getenv("OSS_ENDPOINT", "") or raw_oss_cfg.get("endpoint_url") or raw_oss_cfg.get("endpoint") or ""
    bucket = os.getenv("OSS_BUCKET", "") or raw_oss_cfg.get("bucket", "")
    prefix = str(raw_oss_cfg.get("prefix", "")).strip("/")

    if provider in ("aliyun", "aliyun-oss", "oss"):
        access_key_id = os.getenv("OSS_ACCESS_KEY_ID", "") or raw_oss_cfg.get("access_key_id", "")
        access_key_secret = os.getenv("OSS_ACCESS_KEY_SECRET", "") or raw_oss_cfg.get("access_key_secret", "")
        return {
            "provider": "aliyun",
            "endpoint_url": with_scheme(str(endpoint)),
            "bucket": str(bucket),
            "prefix": prefix,
            "access_key_id": str(access_key_id),
            "access_key_secret": str(access_key_secret),
        }

    access_key = os.getenv(raw_oss_cfg.get("access_key_env", ""), "") or raw_oss_cfg.get("access_key", "")
    secret_key = os.getenv(raw_oss_cfg.get("secret_key_env", ""), "") or raw_oss_cfg.get("secret_key", "")
    return {
        "provider": "s3",
        "endpoint_url": with_scheme(str(endpoint)),
        "bucket": str(bucket),
        "prefix": prefix,
        "access_key": str(access_key),
        "secret_key": str(secret_key),
        "region": str(raw_oss_cfg.get("region", "us-east-1")),
    }


def resolve_mongo_url(raw_mongo_cfg: Dict[str, Any]) -> Tuple[str, str]:
    mongo_url = str(raw_mongo_cfg.get("url", "")).strip()
    db_name = str(raw_mongo_cfg.get("db", "sca")).strip() or "sca"
    if mongo_url:
        return mongo_url, db_name

    host = str(raw_mongo_cfg.get("host", "127.0.0.1")).strip() or "127.0.0.1"
    port = int(raw_mongo_cfg.get("port", 27037))
    user = str(raw_mongo_cfg.get("user", "")).strip()
    password = str(raw_mongo_cfg.get("password", "")).strip()
    if user:
        return f"mongodb://{user}:{password}@{host}:{port}/{db_name}?authSource={db_name}", db_name
    return f"mongodb://{host}:{port}/{db_name}", db_name


def parse_repo_meta(repo_url: str) -> Tuple[str, int]:
    parsed = urlparse(repo_url.strip())
    host = parsed.netloc.lower().split(":", 1)[0]
    if host.startswith("www."):
        host = host[4:]
    allowed_hosts = {"github.com", "gitee.com"}
    if parsed.scheme not in ("http", "https") or host not in allowed_hosts:
        raise ValueError(f"unsupported repo_url: {repo_url}")
    path = parsed.path.strip("/")
    if path.endswith(".git"):
        path = path[:-4]
    parts = [p for p in path.split("/") if p]
    if len(parts) < 2:
        raise ValueError(f"invalid repo path: {repo_url}")
    repo_name = f"{parts[0]}/{parts[1]}"
    # Keep github repo_id stable with historical data, while avoiding cross-host collisions.
    repo_key = repo_name if host == "github.com" else f"{host}/{repo_name}"
    repo_id = int(hashlib.sha1(repo_key.encode("utf-8")).hexdigest()[:8], 16)
    return repo_name, repo_id


def is_non_empty_results(value: Any) -> bool:
    return isinstance(value, dict) and bool(value)


def should_skip_record(payload: Dict[str, Any]) -> Tuple[bool, str]:
    if not payload.get("success", False):
        return True, "success_false"
    if not is_non_empty_results(payload.get("results")):
        return True, "results_empty"
    if not isinstance(payload.get("repo_url"), str) or not payload["repo_url"].strip():
        return True, "repo_url_missing"
    return False, ""


def load_json_bytes(raw: bytes) -> Optional[Dict[str, Any]]:
    try:
        obj = json.loads(raw.decode("utf-8"))
    except Exception:
        return None
    return obj if isinstance(obj, dict) else None


class OSSReader:
    def iter_keys(self, prefix: str) -> Iterator[str]:
        raise NotImplementedError

    def read_bytes(self, key: str) -> bytes:
        raise NotImplementedError


class S3Reader(OSSReader):
    def __init__(self, oss_cfg: Dict[str, Any]) -> None:
        try:
            import boto3  # pylint: disable=import-outside-toplevel
        except ImportError as e:  # noqa: BLE001
            raise RuntimeError("boto3 is required for OSS sync. Install requirements.batch.txt.") from e

        self._bucket = oss_cfg["bucket"]
        self._client = boto3.client(
            "s3",
            endpoint_url=oss_cfg["endpoint_url"],
            aws_access_key_id=oss_cfg["access_key"],
            aws_secret_access_key=oss_cfg["secret_key"],
            region_name=oss_cfg.get("region", "us-east-1"),
        )

    def iter_keys(self, prefix: str) -> Iterator[str]:
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj.get("Key")
                if isinstance(key, str) and key:
                    yield key

    def read_bytes(self, key: str) -> bytes:
        resp = self._client.get_object(Bucket=self._bucket, Key=key)
        return resp["Body"].read()


class AliyunReader(OSSReader):
    def __init__(self, oss_cfg: Dict[str, Any]) -> None:
        try:
            import oss2  # pylint: disable=import-outside-toplevel
        except ImportError as e:  # noqa: BLE001
            raise RuntimeError("oss2 is required for OSS sync. Install requirements.batch.txt.") from e

        auth = oss2.Auth(oss_cfg["access_key_id"], oss_cfg["access_key_secret"])
        self._bucket = oss2.Bucket(auth, oss_cfg["endpoint_url"], oss_cfg["bucket"])
        self._oss2 = oss2

    def iter_keys(self, prefix: str) -> Iterator[str]:
        for obj in self._oss2.ObjectIteratorV2(self._bucket, prefix=prefix):
            key = getattr(obj, "key", "")
            if isinstance(key, str) and key:
                yield key

    def read_bytes(self, key: str) -> bytes:
        return self._bucket.get_object(key).read()


def build_oss_reader(oss_cfg: Dict[str, Any]) -> OSSReader:
    provider = oss_cfg["provider"]
    if provider == "aliyun":
        missing = [k for k in ("endpoint_url", "bucket", "access_key_id", "access_key_secret") if not oss_cfg.get(k)]
        if missing:
            raise RuntimeError(f"aliyun oss config missing: {', '.join(missing)}")
        return AliyunReader(oss_cfg)

    missing = [k for k in ("endpoint_url", "bucket", "access_key", "secret_key") if not oss_cfg.get(k)]
    if missing:
        raise RuntimeError(f"s3 oss config missing: {', '.join(missing)}")
    return S3Reader(oss_cfg)


def flush_bulk(coll, ops: list[UpdateOne]) -> int:
    if not ops:
        return 0
    coll.bulk_write(ops, ordered=False)
    count = len(ops)
    ops.clear()
    return count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Sync per-repo scan JSONs from OSS to Mongo latest collection. "
            "Records with success=false or empty results are skipped."
        )
    )
    parser.add_argument("--config", default=DEFAULT_CONFIG, help="Path to batch_scan.toml")
    parser.add_argument(
        "--collection",
        default=DEFAULT_LATEST_COLLECTION,
        help="Mongo collection for latest repo result",
    )
    parser.add_argument(
        "--prefix",
        default="",
        help=(
            "OSS key prefix override. If empty, use config OSS.prefix. "
            "Example: license-check-results/run_20260326_120000"
        ),
    )
    parser.add_argument(
        "--run-id",
        default="",
        help="Optional run id filter. Example: run_20260326_120000",
    )
    parser.add_argument(
        "--mongo-url",
        default="",
        help=(
            "Mongo URL override. If set, it takes precedence over config [mongodb].url. "
            "Example: mongodb://127.0.0.1:27037/sca"
        ),
    )
    parser.add_argument(
        "--mongo-db",
        default="",
        help="Mongo DB name override (used with --mongo-url when URL has no db path).",
    )
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help="Mongo bulk upsert batch size")
    parser.add_argument("--progress-step", type=int, default=DEFAULT_PROGRESS_STEP, help="Progress print interval")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Do not write Mongo, only print summary",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    cfg_path = Path(args.config).resolve()
    if not cfg_path.exists():
        print(f"config not found: {cfg_path}")
        return 2

    with cfg_path.open("rb") as f:
        cfg = tomllib.load(f)

    oss_cfg = resolve_oss_config(merged_section(cfg, "oss", "OSS"))
    mongo_url, mongo_db = resolve_mongo_url(cfg.get("mongodb", {}))
    if args.mongo_url.strip():
        mongo_url = args.mongo_url.strip()
        parsed = urlparse(mongo_url)
        path_db = parsed.path.strip("/") if parsed.path else ""
        mongo_db = args.mongo_db.strip() or path_db or mongo_db

    prefix = args.prefix.strip("/")
    if not prefix:
        prefix = str(oss_cfg.get("prefix", "")).strip("/")
    if args.run_id:
        run_id = args.run_id.strip("/")
        prefix = "/".join(p for p in (prefix, run_id) if p)
    if prefix:
        prefix = prefix.rstrip("/") + "/"

    reader = build_oss_reader(oss_cfg)
    try:
        client = MongoClient(mongo_url, serverSelectionTimeoutMS=10000)
        client.admin.command("ping")
    except Exception as exc:  # noqa: BLE001
        print(f"mongo connect failed: {type(exc).__name__}: {exc}")
        print("hint: pass --mongo-url mongodb://127.0.0.1:27037/sca if your local mongod does not require auth")
        return 3
    db = client[mongo_db]
    coll = db[args.collection]
    coll.create_index("repo_url", unique=True)
    coll.create_index("timestamp")

    stats = {
        "objects_total": 0,
        "objects_json": 0,
        "parsed_record": 0,
        "skipped_success_false": 0,
        "skipped_results_empty": 0,
        "skipped_repo_url_missing": 0,
        "skipped_not_repo_record": 0,
        "skipped_bad_repo_url": 0,
        "parse_error": 0,
        "synced": 0,
    }

    ops: list[UpdateOne] = []
    now = now_utc_iso()
    progress_step = max(1, int(args.progress_step))
    batch_size = max(1, int(args.batch_size))

    print(f"config: {cfg_path}")
    print(f"oss_provider: {oss_cfg['provider']}")
    print(f"oss_bucket: {oss_cfg['bucket']}")
    print(f"scan_prefix: {prefix or '(all keys)'}")
    print(f"mongo_url: {mongo_url}")
    print(f"mongo_db.collection: {mongo_db}.{args.collection}")
    print(f"mode: {'dry-run' if args.dry_run else 'write'}")

    for key in reader.iter_keys(prefix):
        stats["objects_total"] += 1
        if not key.endswith(".json"):
            continue
        stats["objects_json"] += 1

        try:
            raw = reader.read_bytes(key)
            payload = load_json_bytes(raw)
            if payload is None:
                stats["parse_error"] += 1
                continue
        except Exception:  # noqa: BLE001
            stats["parse_error"] += 1
            continue

        if "repo_url" not in payload or "results" not in payload or "success" not in payload:
            stats["skipped_not_repo_record"] += 1
            continue

        stats["parsed_record"] += 1
        skip, reason = should_skip_record(payload)
        if skip:
            if reason == "success_false":
                stats["skipped_success_false"] += 1
            elif reason == "results_empty":
                stats["skipped_results_empty"] += 1
            else:
                stats["skipped_repo_url_missing"] += 1
            continue

        repo_url = payload["repo_url"].strip()
        try:
            repo_name, repo_id = parse_repo_meta(repo_url)
        except ValueError:
            stats["skipped_bad_repo_url"] += 1
            continue

        timestamp = str(payload.get("finished_at") or payload.get("timestamp") or now)
        branch = str(payload.get("repo_ref") or payload.get("branch") or "").strip() or None
        doc = {
            "task_id": f"oss_{hashlib.sha1(key.encode('utf-8')).hexdigest()[:12]}",
            "repo_url": repo_url,
            "repo_name": repo_name,
            "repo_id": repo_id,
            "branch": branch,
            "results": payload["results"],
            "timestamp": timestamp,
        }

        if args.dry_run:
            stats["synced"] += 1
        else:
            ops.append(UpdateOne({"repo_url": repo_url}, {"$set": doc}, upsert=True))
            if len(ops) >= batch_size:
                stats["synced"] += flush_bulk(coll, ops)

        if stats["objects_total"] % progress_step == 0:
            print(
                f"progress objects={stats['objects_total']} json={stats['objects_json']} "
                f"parsed={stats['parsed_record']} synced={stats['synced']}"
            )

    if not args.dry_run and ops:
        stats["synced"] += flush_bulk(coll, ops)

    print("----- sync summary -----")
    for key in (
        "objects_total",
        "objects_json",
        "parsed_record",
        "skipped_not_repo_record",
        "skipped_success_false",
        "skipped_results_empty",
        "skipped_repo_url_missing",
        "skipped_bad_repo_url",
        "parse_error",
        "synced",
    ):
        print(f"{key}: {stats[key]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
