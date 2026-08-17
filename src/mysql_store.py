"""Small MySQL document-store adapter used by the existing API service."""
from __future__ import annotations

import json
import re
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import pymysql

ASCENDING = 1
DESCENDING = -1


def _load(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode()
    return json.loads(value) if value else {}


class MySQLStore:
    def __init__(self, host: str, port: int, user: str, password: str, database: str) -> None:
        self.config = dict(host=host, port=port, user=user, password=password, database=database, charset="utf8mb4", autocommit=True, connect_timeout=5, cursorclass=pymysql.cursors.DictCursor)

    @contextmanager
    def cursor(self) -> Iterator[Any]:
        conn = pymysql.connect(**self.config)
        try:
            with conn.cursor() as cur:
                yield cur
        finally:
            conn.close()

    def ping(self) -> None:
        with self.cursor() as cur:
            cur.execute("SELECT 1")

    def initialize(self, data_dir: Path) -> None:
        ddl = [
            "CREATE TABLE IF NOT EXISTS license_info (license_key VARCHAR(255) PRIMARY KEY, category VARCHAR(255) NOT NULL DEFAULT '', document_json JSON NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            "CREATE TABLE IF NOT EXISTS license_term (license_key VARCHAR(255) PRIMARY KEY, document_json JSON NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            "CREATE TABLE IF NOT EXISTS license_api_tasks (task_id VARCHAR(64) PRIMARY KEY, task_type VARCHAR(32) NOT NULL DEFAULT 'repo_url', repo_url VARCHAR(1024), repo_name VARCHAR(512), repo_id BIGINT, branch VARCHAR(255), filename VARCHAR(512), package_size BIGINT, task_status VARCHAR(32) NOT NULL, created_at VARCHAR(40) NOT NULL, updated_at VARCHAR(40) NOT NULL, result_json JSON NULL, error TEXT NULL, INDEX idx_task_status_updated(task_status,updated_at), INDEX idx_task_type_created(task_type,created_at), INDEX idx_task_repo_url(repo_url(768))) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            "CREATE TABLE IF NOT EXISTS license_api_repo_latest (repo_url VARCHAR(768) PRIMARY KEY, task_id VARCHAR(64) NOT NULL, repo_name VARCHAR(512), repo_id BIGINT, branch VARCHAR(255), results_json JSON NOT NULL, timestamp VARCHAR(40) NOT NULL, INDEX idx_repo_name_time(repo_name,timestamp)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        ]
        with self.cursor() as cur:
            for item in ddl:
                cur.execute(item)
        self._import_rules(data_dir / "license_info.json", "license_info")
        self._import_rules(data_dir / "license_term.json", "license_term")

    def _import_rules(self, path: Path, table: str) -> None:
        rows = []
        with path.open(encoding="utf-8") as fp:
            for line in fp:
                obj = json.loads(line)
                key = obj.get("key") or obj.get("license_key")
                if key:
                    rows.append((key, str(obj.get("category") or ""), json.dumps(obj, ensure_ascii=False)))
        if table == "license_info":
            sql = "INSERT IGNORE INTO license_info(license_key,category,document_json) VALUES(%s,%s,%s)"
            values = rows
        else:
            sql = "INSERT IGNORE INTO license_term(license_key,document_json) VALUES(%s,%s)"
            values = [(key, doc) for key, _category, doc in rows]
        with self.cursor() as cur:
            for start in range(0, len(values), 500):
                cur.executemany(sql, values[start:start + 500])

    def license_info(self, key: str) -> dict[str, Any]:
        with self.cursor() as cur:
            cur.execute("SELECT document_json FROM license_info WHERE license_key=%s", (key,))
            row = cur.fetchone()
        return _load(row["document_json"]) if row else {}

    def license_term(self, key: str) -> dict[str, Any] | None:
        with self.cursor() as cur:
            cur.execute("SELECT document_json FROM license_term WHERE license_key=%s", (key,))
            row = cur.fetchone()
        return _load(row["document_json"]) if row else None

    def license_category(self, key: str) -> str:
        with self.cursor() as cur:
            cur.execute("SELECT category FROM license_info WHERE license_key=%s", (key,))
            row = cur.fetchone()
        return str(row["category"] or "") if row else ""


class Cursor:
    def __init__(self, rows: list[dict[str, Any]]) -> None: self.rows = rows
    def sort(self, key: Any, direction: int | None = None) -> "Cursor":
        fields = [(key, direction)] if isinstance(key, str) else key
        for field, order in reversed(fields): self.rows.sort(key=lambda row: row.get(field) or "", reverse=order == DESCENDING)
        return self
    def skip(self, count: int) -> "Cursor": self.rows = self.rows[count:]; return self
    def limit(self, count: int) -> "Cursor": self.rows = self.rows[:count]; return self
    def __iter__(self): return iter(self.rows)


class Collection:
    def __init__(self, store: MySQLStore, table: str) -> None: self.store, self.table = store, table
    def create_index(self, *args: Any, **kwargs: Any) -> None: return None
    def _rows(self) -> list[dict[str, Any]]:
        with self.store.cursor() as cur: cur.execute(f"SELECT * FROM {self.table}"); rows = cur.fetchall()
        for row in rows:
            if self.table == "license_api_tasks": row["result"] = _load(row.pop("result_json")) if row.get("result_json") else None
            else: row["results"] = _load(row.pop("results_json"))
        return rows
    def _matches(self, item: dict[str, Any], query: dict[str, Any]) -> bool:
        for key, wanted in query.items():
            value = item.get(key)
            if isinstance(wanted, dict):
                if "$in" in wanted and value not in wanted["$in"]: return False
                if "$regex" in wanted and not re.search(str(wanted["$regex"]), str(value or ""), re.I if "i" in wanted.get("$options", "") else 0): return False
            elif value != wanted: return False
        return True
    def find_one(self, query: dict[str, Any], projection: Any = None, sort: Any = None) -> dict[str, Any] | None:
        rows = [item for item in self._rows() if self._matches(item, query)]
        if sort: rows = list(Cursor(rows).sort(sort))
        return rows[0] if rows else None
    def find(self, query: dict[str, Any], projection: Any = None) -> Cursor: return Cursor([item for item in self._rows() if self._matches(item, query)])
    def count_documents(self, query: dict[str, Any]) -> int: return len([item for item in self._rows() if self._matches(item, query)])
    def _save_task(self, doc: dict[str, Any], insert: bool) -> None:
        fields = ("task_id","task_type","repo_url","repo_name","repo_id","branch","filename","package_size","task_status","created_at","updated_at","result_json","error")
        values = [doc.get(key) for key in fields]
        values[11] = json.dumps(doc["result"], ensure_ascii=False) if doc.get("result") is not None else None
        if insert: sql = f"INSERT INTO {self.table} ({','.join(fields)}) VALUES ({','.join(['%s'] * len(fields))})"
        else: sql = f"UPDATE {self.table} SET " + ','.join(f"{key}=%s" for key in fields[1:]) + " WHERE task_id=%s"; values = values[1:] + [doc["task_id"]]
        with self.store.cursor() as cur: cur.execute(sql, values)
    def insert_one(self, doc: dict[str, Any]) -> None: self._save_task(doc, True)
    def update_one(self, query: dict[str, Any], update: dict[str, Any], upsert: bool = False) -> None:
        doc, changes = self.find_one(query), dict(update.get("$set") or {})
        if self.table == "license_api_tasks":
            if not doc:
                if upsert: doc = dict(query); doc.update(changes); self._save_task(doc, True)
                return
            doc.update(changes); self._save_task(doc, False); return
        if not doc: doc = dict(query)
        doc.update(changes)
        sql = "INSERT INTO license_api_repo_latest(repo_url,task_id,repo_name,repo_id,branch,results_json,timestamp) VALUES(%s,%s,%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE task_id=VALUES(task_id),repo_name=VALUES(repo_name),repo_id=VALUES(repo_id),branch=VALUES(branch),results_json=VALUES(results_json),timestamp=VALUES(timestamp)"
        values = (doc.get("repo_url"),doc.get("task_id"),doc.get("repo_name"),doc.get("repo_id"),doc.get("branch"),json.dumps(doc.get("results") or {},ensure_ascii=False),doc.get("timestamp"))
        with self.store.cursor() as cur: cur.execute(sql, values)
    def update_many(self, query: dict[str, Any], update: dict[str, Any]) -> None:
        for row in self._rows():
            if self._matches(row, query): self.update_one({"task_id": row["task_id"]}, update)
