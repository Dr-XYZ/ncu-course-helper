"""Archive every published NCU course detail HTML response at a stable path.

Unlike dated XML snapshots, each course keeps a single filename; Git commits
preserve all previous versions. An incomplete crawl never replaces the archive.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

ROOT = Path(__file__).resolve().parents[1]
CATALOG = ROOT / "courses_processed.json"
ARCHIVE_DIR = ROOT / "1152" / "course_details"
MANIFEST = ROOT / "1152" / "course_details_manifest.json"
BASE_URL = "https://cis.ncu.edu.tw/Course/main/support/courseDetail.html"
MAX_WORKERS = 5
USER_AGENT = "Mozilla/5.0 (compatible; NCUCourseHelper/1.0; course detail backup)"
_thread_local = threading.local()


def course_ids(catalog_path: Path) -> list[str]:
    source = json.loads(catalog_path.read_text(encoding="utf-8"))
    courses = source.get("courses")
    if not isinstance(courses, list) or not courses:
        raise ValueError("The course catalog is missing or empty")
    ids = [str(course.get("課程編號", "")) for course in courses if isinstance(course, dict)]
    if len(ids) != len(courses) or any(not re.fullmatch(r"[0-9]+", value) for value in ids):
        raise ValueError("The course catalog contains invalid course IDs")
    if len(set(ids)) != len(ids):
        raise ValueError("The course catalog contains duplicate course IDs")
    return sorted(ids)


def thread_session() -> requests.Session:
    if not hasattr(_thread_local, "session"):
        session = requests.Session()
        retries = Retry(
            total=3,
            connect=3,
            read=2,
            backoff_factor=1,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(("GET",)),
            respect_retry_after_header=True,
        )
        session.mount("https://", HTTPAdapter(max_retries=retries, pool_connections=2, pool_maxsize=2))
        session.headers.update({"User-Agent": USER_AGENT, "Accept-Language": "zh-TW,zh;q=0.9"})
        _thread_local.session = session
    return _thread_local.session


def get_detail(serial: str) -> bytes:
    response = thread_session().get(BASE_URL, params={"crs": serial}, timeout=(10, 30))
    response.raise_for_status()
    final = urlparse(response.url)
    if (
        final.scheme != "https"
        or final.hostname != "cis.ncu.edu.tw"
        or final.path != "/Course/main/support/courseDetail.html"
        or parse_qs(final.query).get("crs") != [serial]
    ):
        raise ValueError(f"Unexpected redirect for course {serial}: {response.url}")
    body = response.content
    content_type = response.headers.get("Content-Type", "").lower()
    if (
        len(body) < 200
        or ("html" not in content_type and content_type)
        or not any(marker in body.lower() for marker in (b"<html", b"<!doctype", b"<body", b"<table"))
    ):
        raise ValueError(f"Invalid HTML detail page for course {serial} ({len(body)} bytes)")
    return body


def archive_details(
    catalog_path: Path = CATALOG,
    archive_dir: Path = ARCHIVE_DIR,
    manifest_path: Path = MANIFEST,
    fetch=get_detail,
    max_workers: int = MAX_WORKERS,
) -> dict:
    serials = course_ids(catalog_path)
    print(f"Fetching {len(serials)} course detail pages from {BASE_URL}", flush=True)
    # Try the requested example early; a blocked/changed endpoint aborts before mass requests.
    probe = "51006" if "51006" in serials else serials[0]
    with tempfile.TemporaryDirectory(prefix="ncu-course-detail-") as staging_name:
        staging = Path(staging_name)
        first = fetch(probe)
        (staging / f"{probe}.html").write_bytes(first)
        fingerprints = {probe: {"bytes": len(first), "sha256": hashlib.sha256(first).hexdigest()}}
        errors = {}
        remaining = [serial for serial in serials if serial != probe]
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {pool.submit(fetch, serial): serial for serial in remaining}
            for completed, future in enumerate(as_completed(futures), 1):
                serial = futures[future]
                try:
                    content = future.result()
                    (staging / f"{serial}.html").write_bytes(content)
                    fingerprints[serial] = {
                        "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()
                    }
                except Exception as error:
                    errors[serial] = str(error)
                if completed % 100 == 0 or completed == len(remaining):
                    print(f"Detail pages: {completed + 1}/{len(serials)}; errors={len(errors)}", flush=True)
        if errors:
            sample = "; ".join(f"{serial}: {error}" for serial, error in sorted(errors.items())[:15])
            raise RuntimeError(
                f"Detail archive incomplete ({len(errors)}/{len(serials)} failed). "
                f"Preserving previous backup. {sample}"
            )
        if len(fingerprints) != len(serials):
            raise RuntimeError("Course detail backup is incomplete; refusing to replace existing files")

        archive_dir.mkdir(parents=True, exist_ok=True)
        updated = 0
        for serial in serials:
            final = archive_dir / f"{serial}.html"
            staged = staging / f"{serial}.html"
            if final.is_file() and hashlib.sha256(final.read_bytes()).hexdigest() == fingerprints[serial]["sha256"]:
                continue
            temporary = archive_dir / f".{serial}.html.tmp"
            try:
                shutil.copyfile(staged, temporary)
                os.replace(temporary, final)
            finally:
                temporary.unlink(missing_ok=True)
            updated += 1

        manifest_data = {
            "source": BASE_URL,
            "catalog": str(catalog_path.relative_to(ROOT)) if catalog_path.is_relative_to(ROOT) else str(catalog_path),
            "checked_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "course_count": len(serials),
            "pages": {serial: fingerprints[serial] for serial in serials},
        }
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_manifest = manifest_path.with_suffix(".json.tmp")
        try:
            temporary_manifest.write_text(
                json.dumps(manifest_data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            os.replace(temporary_manifest, manifest_path)
        finally:
            temporary_manifest.unlink(missing_ok=True)
    print(f"Backed up {len(serials)} HTML detail pages ({updated} changed); Git retains old revisions.")
    return manifest_data


def main() -> None:
    archive_details()


if __name__ == "__main__":
    main()
