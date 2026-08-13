import hashlib
import os
import re
import shutil
import subprocess
import tarfile
import traceback
import zipfile
from ctypes import CDLL
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fastapi import BackgroundTasks, FastAPI, File, HTTPException, Query, UploadFile
from pydantic import BaseModel, Field
from pymongo import ASCENDING, DESCENDING, MongoClient

from localconfig import local_mongodb_db, local_mongodb_host, local_mongodb_port, local_mongodb_url


DEFAULT_HOST = os.getenv("LICENSE_API_HOST", "0.0.0.0")
DEFAULT_PORT = int(os.getenv("LICENSE_API_PORT", "8002"))
WORK_DIR = Path(os.getenv("LICENSE_API_WORK_DIR", "/tmp/license-api-work"))
UPLOAD_MAX_BYTES = int(os.getenv("LICENSE_API_UPLOAD_MAX_BYTES", str(500 * 1024 * 1024)))
EXTRACT_MAX_BYTES = int(os.getenv("LICENSE_API_EXTRACT_MAX_BYTES", str(2 * 1024 * 1024 * 1024)))
EXTRACT_MAX_FILES = int(os.getenv("LICENSE_API_EXTRACT_MAX_FILES", "20000"))
MAX_SEARCH_RESULTS = 200
DEFAULT_PAGE_SIZE = 20
MAX_PAGE_SIZE = 200

TASK_COLL_NAME = os.getenv("LICENSE_TASK_COLLECTION", "license_api_tasks")
LATEST_COLL_NAME = os.getenv("LICENSE_LATEST_COLLECTION", "license_api_repo_latest")

_MONGO_CLIENT: MongoClient | None = None
_COLL_TASKS = None
_COLL_LATEST = None
_MONGO_URL_IN_USE: str | None = None

_GITHUB_PATH_RE = re.compile(r"^/([^/]+)/([^/]+?)(?:\.git)?/?$")
_LOOKUP_ALLOWED_HOSTS = {"github.com", "gitee.com", "gitcode.com", "gitlink.org.cn"}
_PACKAGE_SUFFIXES = (".tar.gz", ".tar.bz2", ".tar.xz", ".tgz", ".tar", ".zip", ".whl")


def _ensure_icu_runtime_path() -> None:
    try:
        CDLL("libicui18n.so.78")
        return
    except OSError:
        pass

    home = Path.home()
    candidates: list[Path] = [
        Path(os.getenv("CONDA_PREFIX", "")) / "lib",
        home / "miniconda3" / "envs" / "lc" / "lib",
        home / "miniconda3" / "lib",
        Path("/opt/conda/lib"),
    ]
    for p in Path("/home").glob("*/miniconda3/envs/*/lib"):
        candidates.append(p)
    for p in Path("/home").glob("*/miniconda3/lib"):
        candidates.append(p)

    current = os.getenv("LD_LIBRARY_PATH", "")
    parts = [p for p in current.split(":") if p]

    for cand in candidates:
        if not cand.exists():
            continue
        if any(cand.glob("libicui18n.so*")) and str(cand) not in parts:
            parts.insert(0, str(cand))
            os.environ["LD_LIBRARY_PATH"] = ":".join(parts)
            break


def prepare_env() -> None:
    os.environ.setdefault("LANG", "C.UTF-8")
    os.environ.setdefault("LC_ALL", "C.UTF-8")
    os.environ.setdefault("SCANCODE_CACHE", "/mnt/huayuan/scancode-cache")
    os.environ.setdefault("SCANCODE_TEMP", "/mnt/huayuan/scancode-tmp")
    os.environ.setdefault("TMPDIR", "/mnt/huayuan/scancode-tmp")
    os.environ.setdefault("TEMP", "/mnt/huayuan/scancode-tmp")
    os.environ.setdefault("TMP", "/mnt/huayuan/scancode-tmp")
    _ensure_icu_runtime_path()


def _ts() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _normalize_repo_url(repo_url: str) -> tuple[str, str]:
    parsed = urlparse(repo_url.strip())
    if parsed.scheme not in ("http", "https"):
        raise ValueError("repo_url must start with http:// or https://")
    if parsed.netloc.lower() != "github.com":
        raise ValueError("repo_url must be a GitHub repository URL")

    m = _GITHUB_PATH_RE.match(parsed.path.strip())
    if not m:
        raise ValueError("repo_url format is invalid")

    repo_name = f"{m.group(1)}/{m.group(2)}"
    normalized_url = f"https://github.com/{repo_name}"
    return repo_name, normalized_url


def _repo_meta(repo_url: str) -> tuple[str, int, str]:
    repo_name, normalized_url = _normalize_repo_url(repo_url)
    repo_id = int(hashlib.sha1(repo_name.encode("utf-8")).hexdigest()[:8], 16)
    return repo_name, repo_id, normalized_url


def _lookup_repo_meta(repo_url: str) -> tuple[str, str]:
    parsed = urlparse(repo_url.strip())
    if parsed.scheme not in ("http", "https"):
        raise ValueError("repo_url must start with http:// or https://")
    host = parsed.netloc.lower().split(":", 1)[0]
    if host.startswith("www."):
        host = host[4:]
    if host not in _LOOKUP_ALLOWED_HOSTS:
        raise ValueError("repo_url must be a GitHub, Gitee, GitCode or GitLink repository URL")

    path = parsed.path.strip("/")
    if path.endswith(".git"):
        path = path[:-4]
    parts = [p for p in path.split("/") if p]
    if len(parts) < 2:
        raise ValueError("repo_url format is invalid")

    repo_name = f"{parts[0]}/{parts[1]}"
    normalized_url = f"https://{host}/{repo_name}"
    return repo_name, normalized_url


def _strip_git_suffix_url(repo_url: str) -> str:
    parsed = urlparse(repo_url.strip())
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("invalid repo_url")
    path = parsed.path.strip("/")
    if path.endswith(".git"):
        path = path[:-4]
    parts = [p for p in path.split("/") if p]
    if len(parts) < 2:
        raise ValueError("invalid repo path")
    return f"{parsed.scheme}://{parsed.netloc}/{parts[0]}/{parts[1]}"


def _public_repo_url(repo_name: Any, repo_url: Any) -> str:
    if isinstance(repo_url, str) and repo_url:
        try:
            return _strip_git_suffix_url(repo_url)
        except ValueError:
            return repo_url
    if isinstance(repo_name, str) and repo_name and "/" in repo_name:
        return f"https://github.com/{repo_name}"
    return ""


def _task_public_status(task: dict[str, Any]) -> str:
    raw = task.get("task_status", "not_found")
    if raw in ("submit", "running"):
        return "submit"
    return raw


def _build_license_categories(results: dict[str, Any]) -> dict[str, str]:
    categories: dict[str, str] = {}
    license_count = results.get("license_count:")
    if not isinstance(license_count, list):
        return categories

    for item in license_count:
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        category = item.get("category")
        if isinstance(name, str) and name and isinstance(category, str):
            categories[name] = category
    return categories


def _build_license_file_stats(results: dict[str, Any]) -> list[dict[str, Any]]:
    tree = results.get("license_tree:")
    if not isinstance(tree, dict):
        return []

    license_categories = _build_license_categories(results)
    license_to_files: dict[str, set[str]] = {}

    def walk(node: Any, parent_path: str) -> None:
        if not isinstance(node, dict):
            return
        name = node.get("name")
        node_name = name if isinstance(name, str) else ""
        children = node.get("children")
        if not isinstance(children, list):
            children = []

        current_path = parent_path
        if node_name and node_name != "project":
            current_path = f"{parent_path}/{node_name}" if parent_path else node_name

        if not children:
            values = node.get("value")
            if not isinstance(values, list):
                values = [values] if values else []
            if not current_path:
                return
            for item in values:
                if not isinstance(item, str) or not item:
                    continue
                license_to_files.setdefault(item, set()).add(current_path)
            return

        for child in children:
            walk(child, current_path)

    walk(tree, "")

    stats: list[dict[str, Any]] = []
    for license_key in sorted(license_to_files):
        files = sorted(license_to_files[license_key])
        stats.append(
            {
                "license": license_key,
                "category": license_categories.get(license_key, ""),
                "file_count": len(files),
                "files": files,
            }
        )
    return stats


def _decorate_results(results: dict[str, Any]) -> dict[str, Any]:
    decorated = dict(results)
    conflicts = decorated.get("license_conflict:")
    decorated["conflict_count"] = len(conflicts) if isinstance(conflicts, list) else 0
    decorated["license_file_stats"] = _build_license_file_stats(results)
    return decorated


def _clone_repo(repo_url: str, target_dir: Path, branch: str | None = None) -> None:
    if target_dir.exists():
        shutil.rmtree(target_dir, ignore_errors=True)
    target_dir.parent.mkdir(parents=True, exist_ok=True)

    cmd = [
        "git",
        "clone",
        "--depth",
        "1",
    ]
    if branch:
        cmd.extend(["--branch", branch, "--single-branch"])
    cmd.extend([repo_url, str(target_dir)])
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=1800,
    )
    if proc.returncode != 0:
        stderr = (proc.stderr or "").strip()
        stdout = (proc.stdout or "").strip()
        detail = stderr or stdout or f"git clone failed with code {proc.returncode}"
        raise RuntimeError(detail)


def _is_safe_archive_path(name: str) -> bool:
    path = Path(name)
    return bool(name) and not path.is_absolute() and ".." not in path.parts


def _validate_archive_size(file_count: int, total_size: int, item_size: int) -> tuple[int, int]:
    if item_size < 0 or item_size > EXTRACT_MAX_BYTES:
        raise ValueError("archive contains an invalid or oversized member")
    file_count += 1
    total_size += item_size
    if file_count > EXTRACT_MAX_FILES:
        raise ValueError(f"archive contains more than {EXTRACT_MAX_FILES} files")
    if total_size > EXTRACT_MAX_BYTES:
        raise ValueError(f"archive expands beyond {EXTRACT_MAX_BYTES} bytes")
    return file_count, total_size


def _extract_package(archive_path: Path, target_dir: Path) -> None:
    """Safely extract supported source package archives into target_dir."""
    target_dir.mkdir(parents=True, exist_ok=True)
    file_count = 0
    total_size = 0
    suffix = archive_path.name.lower()

    if suffix.endswith((".zip", ".whl")):
        with zipfile.ZipFile(archive_path) as archive:
            members = archive.infolist()
            for item in members:
                if not _is_safe_archive_path(item.filename):
                    raise ValueError("archive contains an unsafe path")
                # Unix symlink file type in external attributes.
                if (item.external_attr >> 16) & 0o170000 == 0o120000:
                    raise ValueError("archive contains a symbolic link")
                if not item.is_dir():
                    file_count, total_size = _validate_archive_size(file_count, total_size, item.file_size)
            archive.extractall(target_dir)
        return

    if suffix.endswith((".tar", ".tar.gz", ".tar.bz2", ".tar.xz", ".tgz")):
        with tarfile.open(archive_path, "r:*") as archive:
            members = archive.getmembers()
            for item in members:
                if not _is_safe_archive_path(item.name):
                    raise ValueError("archive contains an unsafe path")
                if item.issym() or item.islnk() or item.isdev() or item.isfifo():
                    raise ValueError("archive contains an unsupported link or special file")
                if item.isfile():
                    file_count, total_size = _validate_archive_size(file_count, total_size, item.size)
            archive.extractall(target_dir, filter="data")
        return

    raise ValueError("unsupported package format")


def _run_package_task(task_id: str) -> None:
    prepare_env()
    try:
        coll_tasks, _ = _mongo_collections()
    except Exception:
        return

    task = coll_tasks.find_one({"task_id": task_id}, {"_id": 0})
    if not task:
        return

    coll_tasks.update_one(
        {"task_id": task_id},
        {"$set": {"task_status": "running", "updated_at": _ts(), "error": None}},
    )
    task_dir = WORK_DIR / task_id
    archive_path = task_dir / "upload" / str(task["filename"])
    source_dir = task_dir / "source"
    try:
        _extract_package(archive_path, source_dir)
        from http_license_api import license_check

        success, results, message = license_check(str(source_dir))
        if not success:
            raise RuntimeError(message)
        coll_tasks.update_one(
            {"task_id": task_id},
            {"$set": {"task_status": "success", "result": results or {}, "updated_at": _ts(), "error": None}},
        )
    except Exception as exc:
        coll_tasks.update_one(
            {"task_id": task_id},
            {"$set": {"task_status": "failed", "updated_at": _ts(), "error": str(exc).strip() or traceback.format_exc()}},
        )
    finally:
        shutil.rmtree(task_dir, ignore_errors=True)


def _mongo_collections():
    global _MONGO_CLIENT, _COLL_TASKS, _COLL_LATEST, _MONGO_URL_IN_USE
    if _COLL_TASKS is not None and _COLL_LATEST is not None:
        return _COLL_TASKS, _COLL_LATEST

    url_candidates: list[str] = []
    custom_url = os.getenv("LICENSE_API_MONGODB_URL", "").strip()
    if custom_url:
        url_candidates.append(custom_url)
    url_candidates.extend(
        [
            local_mongodb_url,
            f"mongodb://{local_mongodb_host}:{local_mongodb_port}/{local_mongodb_db}",
            f"mongodb://{local_mongodb_host}:{local_mongodb_port}",
        ]
    )

    last_exc: Exception | None = None
    selected_client: MongoClient | None = None
    for url in dict.fromkeys(url_candidates):
        try:
            client = MongoClient(url, serverSelectionTimeoutMS=5000)
            client.admin.command("ping")
            selected_client = client
            _MONGO_URL_IN_USE = url
            break
        except Exception as exc:
            last_exc = exc
            continue

    if selected_client is None:
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("no mongodb url candidates available")

    _MONGO_CLIENT = selected_client
    db = _MONGO_CLIENT[local_mongodb_db]
    _COLL_TASKS = db[TASK_COLL_NAME]
    _COLL_LATEST = db[LATEST_COLL_NAME]

    _COLL_TASKS.create_index([("task_id", ASCENDING)], unique=True)
    _COLL_TASKS.create_index([("repo_url", ASCENDING)])
    _COLL_TASKS.create_index([("updated_at", ASCENDING)])

    _COLL_LATEST.create_index([("repo_url", ASCENDING)], unique=True)
    _COLL_LATEST.create_index([("repo_name", ASCENDING)])
    _COLL_LATEST.create_index([("timestamp", ASCENDING)])
    return _COLL_TASKS, _COLL_LATEST


def _collections_or_503():
    try:
        return _mongo_collections()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"mongodb unavailable: {exc}") from exc


def _run_license_task(task_id: str) -> None:
    prepare_env()
    try:
        coll_tasks, coll_latest = _mongo_collections()
    except Exception:
        return

    task = coll_tasks.find_one({"task_id": task_id}, {"_id": 0})
    if not task:
        return

    coll_tasks.update_one(
        {"task_id": task_id},
        {
            "$set": {
                "task_status": "running",
                "updated_at": _ts(),
                "error": None,
            }
        },
    )

    repo_url = task["repo_url"]
    repo_name = task["repo_name"]
    repo_id = task["repo_id"]
    branch = str(task.get("branch") or "").strip() or None
    repo_dir = WORK_DIR / task_id / "repo"

    try:
        _clone_repo(repo_url, repo_dir, branch=branch)

        from http_license_api import license_check

        success, results, message = license_check(str(repo_dir))
        if not success:
            raise RuntimeError(message)

        final_results = results or {}
        now = _ts()
        coll_tasks.update_one(
            {"task_id": task_id},
            {
                "$set": {
                    "task_status": "success",
                    "result": final_results,
                    "updated_at": now,
                    "error": None,
                }
            },
        )
        coll_latest.update_one(
            {"repo_url": repo_url},
            {
                "$set": {
                    "task_id": task_id,
                    "repo_url": repo_url,
                    "repo_name": repo_name,
                    "repo_id": repo_id,
                    "branch": branch,
                    "results": final_results,
                    "timestamp": now,
                }
            },
            upsert=True,
        )
    except Exception as exc:
        now = _ts()
        err = str(exc).strip() or traceback.format_exc()
        coll_tasks.update_one(
            {"task_id": task_id},
            {
                "$set": {
                    "task_status": "failed",
                    "updated_at": now,
                    "error": err,
                }
            },
        )
    finally:
        shutil.rmtree(repo_dir.parent, ignore_errors=True)


class RepoUrlRequest(BaseModel):
    repo_url: str = Field(..., description="github 仓库地址")
    branch: str | None = Field(None, description="可选分支名，例如 main")


app = FastAPI(
    title="License Analysis API",
    version="1.0.0",
    description="许可证分析接口服务",
)


@app.on_event("startup")
def on_startup() -> None:
    prepare_env()
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    try:
        coll_tasks, _ = _mongo_collections()
        coll_tasks.update_many(
            {"task_status": {"$in": ["submit", "running"]}},
            {
                "$set": {
                    "task_status": "failed",
                    "error": "service restarted before task completion",
                    "updated_at": _ts(),
                }
            },
        )
    except Exception:
        # Mongo connectivity is checked per request to avoid blocking service startup.
        pass


@app.get("/health")
def health() -> dict[str, Any]:
    return {
        "status": "success",
        "service": "license-analysis",
        "port": DEFAULT_PORT,
        "timestamp": _ts(),
    }


@app.post("/api/license/v1/metrics/generate")
def create_generate_task(
    payload: RepoUrlRequest, background_tasks: BackgroundTasks
) -> dict[str, Any]:
    repo_url_raw = payload.repo_url.strip()
    branch = (payload.branch or "").strip() or None
    try:
        repo_name, repo_id, repo_url = _repo_meta(repo_url_raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    coll_tasks, _ = _collections_or_503()
    task_id = f"task_{hashlib.sha1((repo_url + _ts()).encode('utf-8')).hexdigest()[:8]}"
    now = _ts()
    task = {
        "task_id": task_id,
        "repo_url": repo_url,
        "repo_name": repo_name,
        "repo_id": repo_id,
        "branch": branch,
        "task_status": "submit",
        "created_at": now,
        "updated_at": now,
        "result": None,
        "error": None,
    }
    coll_tasks.update_one({"task_id": task_id}, {"$set": task}, upsert=True)
    background_tasks.add_task(_run_license_task, task_id)

    return {
        "status": "submitted",
        "message": "License profiling task submitted successfully",
        "task_id": task_id,
        "repo_name": repo_name,
        "repo_id": repo_id,
        "branch": branch,
        "upstream_status": 200,
        "timestamp": now,
    }


@app.post("/api/license/v1/packages/upload", status_code=202)
async def create_package_upload_task(
    background_tasks: BackgroundTasks,
    package: UploadFile = File(..., description="待检测的软件包：zip、whl、tar、tar.gz、tar.bz2、tar.xz 或 tgz"),
) -> dict[str, Any]:
    """Upload a source package and scan it asynchronously.

    Archives are validated before extraction to prevent path traversal, links and
    decompression bombs. The original upload and extracted sources are removed
    after task completion; the result remains in MongoDB.
    """
    raw_name = package.filename or ""
    filename = Path(raw_name).name
    if not filename or filename != raw_name or not filename.lower().endswith(_PACKAGE_SUFFIXES):
        raise HTTPException(status_code=400, detail="unsupported package filename or format")

    coll_tasks, _ = _collections_or_503()
    task_id = f"pkg_{hashlib.sha1((filename + _ts()).encode('utf-8')).hexdigest()[:12]}"
    upload_dir = WORK_DIR / task_id / "upload"
    upload_path = upload_dir / filename
    upload_dir.mkdir(parents=True, exist_ok=False)
    size = 0
    try:
        with upload_path.open("wb") as output:
            while chunk := await package.read(1024 * 1024):
                size += len(chunk)
                if size > UPLOAD_MAX_BYTES:
                    raise HTTPException(status_code=413, detail=f"package exceeds {UPLOAD_MAX_BYTES} byte upload limit")
                output.write(chunk)
    except HTTPException:
        shutil.rmtree(upload_dir.parent, ignore_errors=True)
        raise
    except Exception as exc:
        shutil.rmtree(upload_dir.parent, ignore_errors=True)
        raise HTTPException(status_code=500, detail=f"failed to store package: {exc}") from exc
    finally:
        await package.close()

    now = _ts()
    task = {
        "task_id": task_id,
        "task_type": "package_upload",
        "filename": filename,
        "package_size": size,
        "task_status": "submit",
        "created_at": now,
        "updated_at": now,
        "result": None,
        "error": None,
    }
    try:
        coll_tasks.insert_one(task)
    except Exception as exc:
        shutil.rmtree(upload_dir.parent, ignore_errors=True)
        raise HTTPException(status_code=503, detail=f"failed to create task: {exc}") from exc
    background_tasks.add_task(_run_package_task, task_id)
    return {
        "status": "submitted",
        "message": "Package license analysis task submitted successfully",
        "task_id": task_id,
        "task_type": "package_upload",
        "filename": filename,
        "package_size": size,
        "timestamp": now,
    }


@app.get("/api/license/v1/task/{task_id}")
def query_task_status(task_id: str) -> dict[str, Any]:
    coll_tasks, coll_latest = _collections_or_503()
    task = coll_tasks.find_one({"task_id": task_id}, {"_id": 0})
    if not task:
        latest = coll_latest.find_one({"task_id": task_id}, {"_id": 0})
        if not latest:
            return {
                "status": "success",
                "task_id": task_id,
                "task_status": "not_found",
                "timestamp": _ts(),
            }
        return {
            "status": "success",
            "task_id": task_id,
            "task_status": "success",
            "branch": latest.get("branch"),
            "timestamp": latest.get("timestamp", _ts()),
        }

    resp = {
        "status": "success",
        "task_id": task_id,
        "task_type": task.get("task_type", "repo_url"),
        "task_status": _task_public_status(task),
        "branch": task.get("branch"),
        "timestamp": task.get("updated_at", _ts()),
    }
    if task.get("task_status") == "failed" and task.get("error"):
        resp["error"] = task["error"]
    return resp


@app.get("/api/license/v1/result/{task_id}")
def get_task_result(task_id: str) -> dict[str, Any]:
    coll_tasks, coll_latest = _collections_or_503()
    task = coll_tasks.find_one({"task_id": task_id}, {"_id": 0})
    if not task:
        latest = coll_latest.find_one({"task_id": task_id}, {"_id": 0})
        if not latest:
            return {
                "status": "success",
                "task_id": task_id,
                "task_status": "not_found",
                "timestamp": _ts(),
            }
        return {
            "status": "success",
            "task_id": task_id,
            "task_status": "success",
            "repo_name": latest.get("repo_name"),
            "repo_id": latest.get("repo_id"),
            "repo_url": _public_repo_url(latest.get("repo_name"), latest.get("repo_url")),
            "branch": latest.get("branch"),
            "results": _decorate_results(latest.get("results") or {}),
            "timestamp": latest.get("timestamp", _ts()),
        }

    status = _task_public_status(task)
    if status == "submit":
        return {
            "status": "success",
            "task_id": task_id,
            "task_status": "submit",
            "timestamp": task.get("updated_at", _ts()),
        }
    if status == "failed":
        return {
            "status": "success",
            "task_id": task_id,
            "task_status": "failed",
            "error": task.get("error", ""),
            "timestamp": task.get("updated_at", _ts()),
        }

    return {
        "status": "success",
        "task_id": task_id,
        "task_type": task.get("task_type", "repo_url"),
        "task_status": "success",
        "filename": task.get("filename"),
        "repo_name": task.get("repo_name"),
        "repo_id": task.get("repo_id"),
        "repo_url": _public_repo_url(task.get("repo_name"), task.get("repo_url")),
        "branch": task.get("branch"),
        "results": _decorate_results(task.get("result") or {}),
        "timestamp": task.get("updated_at", _ts()),
    }


@app.post("/api/license/v1/metrics/query")
def query_metrics(payload: RepoUrlRequest) -> dict[str, Any]:
    repo_url_raw = payload.repo_url.strip()
    try:
        repo_name, repo_url = _lookup_repo_meta(repo_url_raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    _, coll_latest = _collections_or_503()
    rec = coll_latest.find_one({"repo_url": repo_url}, {"_id": 0})
    if not rec:
        rec = coll_latest.find_one({"repo_url": f"{repo_url}.git"}, {"_id": 0})
    if not rec:
        rec = coll_latest.find_one({"repo_name": repo_name}, {"_id": 0}, sort=[("timestamp", DESCENDING)])
    if not rec:
        return {
            "status": "success",
            "repo_url": repo_url,
            "result_status": "not_found",
            "timestamp": _ts(),
        }
    return {
        "status": "success",
        "repo_url": _public_repo_url(rec.get("repo_name"), rec.get("repo_url")),
        "task_id": rec.get("task_id"),
        "task_status": "success",
        "repo_name": rec.get("repo_name"),
        "repo_id": rec.get("repo_id"),
        "branch": rec.get("branch"),
        "results": _decorate_results(rec.get("results") or {}),
        "timestamp": rec.get("timestamp", _ts()),
    }


@app.get("/api/license/v1/metrics/repos/count")
def query_repo_count() -> dict[str, Any]:
    _, coll_latest = _collections_or_503()
    repo_count = coll_latest.count_documents({})
    return {
        "status": "success",
        "repo_count": repo_count,
        "timestamp": _ts(),
    }


@app.get("/api/license/v1/metrics/repos/search")
def search_repos(keyword: str = Query(..., description="仓库名称关键词")) -> dict[str, Any]:
    _, coll_latest = _collections_or_503()
    key = keyword.strip()
    regex = re.escape(key)
    cursor = (
        coll_latest.find(
            {"repo_name": {"$regex": regex, "$options": "i"}},
            {"_id": 0, "repo_id": 1, "repo_name": 1, "repo_url": 1},
        )
        .sort("repo_name", ASCENDING)
        .limit(MAX_SEARCH_RESULTS)
    )
    rows = [
        {
            "repo_id": item.get("repo_id"),
            "repo_name": item.get("repo_name"),
            "url": _public_repo_url(item.get("repo_name"), item.get("repo_url")),
        }
        for item in cursor
    ]
    return {
        "status": "success",
        "keyword": keyword,
        "count": len(rows),
        "repos": rows,
        "timestamp": _ts(),
    }


@app.get("/api/license/v1/metrics/repos/analyzed")
def list_analyzed_repos(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE, description="每页条数，最大 200"),
    keyword: str = Query("", description="可选仓库名称关键词过滤"),
) -> dict[str, Any]:
    _, coll_latest = _collections_or_503()
    key = keyword.strip()
    query: dict[str, Any] = {}
    if key:
        query = {"repo_name": {"$regex": re.escape(key), "$options": "i"}}

    total = coll_latest.count_documents(query)
    max_page = (total + page_size - 1) // page_size if total else 0
    skip = (page - 1) * page_size
    cursor = (
        coll_latest.find(
            query,
            {"_id": 0, "task_id": 1, "repo_id": 1, "repo_name": 1, "repo_url": 1, "branch": 1, "timestamp": 1},
        )
        .sort([("timestamp", DESCENDING), ("repo_name", ASCENDING)])
        .skip(skip)
        .limit(page_size)
    )
    rows = [
        {
            "task_id": item.get("task_id"),
            "repo_id": item.get("repo_id"),
            "repo_name": item.get("repo_name"),
            "repo_url": _public_repo_url(item.get("repo_name"), item.get("repo_url")),
            "branch": item.get("branch"),
            "updated_at": item.get("timestamp"),
        }
        for item in cursor
    ]

    return {
        "status": "success",
        "page": page,
        "page_size": page_size,
        "total": total,
        "max_page": max_page,
        "count": len(rows),
        "keyword": key,
        "repos": rows,
        "timestamp": _ts(),
    }
