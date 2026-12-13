import json
import logging
import math
import re
import sqlite3
import time
from copy import deepcopy
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

API_BASE_URL = "http://127.0.0.1:8000/api/v1/assets"
DB_PATH = "assets.db"

#  HTTP behaviour
REQUEST_TIMEOUT = (3.05, 10)  # (connect, read) seconds
MAX_RETRIES = 5               # retries per page, on top of the first attempt
BACKOFF_BASE_SECONDS = 0.5
BACKOFF_MAX_SECONDS = 30.0
MAX_RETRY_AFTER_SECONDS = 60.0
MAX_PAGES = 1000              # hard stop against a misbehaving API

#  PII / secret scrubbing
REDACTED = "[REDACTED]"
REDACTED_EMAIL = "[REDACTED_EMAIL]"

# Any metadata key that looks like it holds a credential is redacted wholesale.
SENSITIVE_KEY_RE = re.compile(
    r"(api[_-]?key|secret|token|passw(or)?d|passwd|pwd|credential|authorization"
    r"|bearer|cookie|private[_-]?key|access[_-]?key)",
    re.IGNORECASE,
)
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
# Credential-shaped values that may hide inside free text under an innocent key.
SECRET_VALUE_RE = re.compile(
    r"\b(?:sk|pk|rk)[-_](?:live|test)[-_][A-Za-z0-9]+"
    r"|\btok_[A-Za-z0-9_]+"
    r"|\bAKIA[0-9A-Z]{16}\b"
    r"|\bgh[pousr]_[A-Za-z0-9]{20,}"
    r"|\bxox[abprs]-[A-Za-z0-9\-]+"
    r"|\beyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+"
    r"|\bBearer\s+[A-Za-z0-9._~+/\-]+=*",
    re.IGNORECASE,
)

logger = logging.getLogger(__name__)

# Database

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS asset_owners (owner_id TEXT PRIMARY KEY, owner_name TEXT NOT NULL, department TEXT NOT NULL)")
    cur.executemany("INSERT OR IGNORE INTO asset_owners VALUES (?, ?, ?)", [
        ("own-1", "Alice Sharma", "Security"), ("own-2", "Bob Verma", "Data Platform"), ("own-3", "Charlie Rao", "AI Engineering"),
    ])

    # A table created by the old version has no primary key, so ON CONFLICT cannot
    # work on it (and it holds duplicated rows and unscrubbed secrets). The data is
    # re-fetched from the API on every run, so it is safe to rebuild it.
    columns = cur.execute("PRAGMA table_info(cloud_assets)").fetchall()
    if columns and not any(col[1] == "asset_id" and col[5] for col in columns):
        logger.warning("Rebuilding legacy cloud_assets table (no primary key)")
        cur.execute("DROP TABLE cloud_assets")

    cur.execute(
        "CREATE TABLE IF NOT EXISTS cloud_assets ("
        "asset_id TEXT PRIMARY KEY, name TEXT, tenant_id TEXT NOT NULL, owner_id TEXT, "
        "provider TEXT, risk_score INTEGER, region TEXT, raw_metadata TEXT)"
    )
    conn.commit()
    return conn


# API collector

def _backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE_SECONDS * (2 ** attempt), BACKOFF_MAX_SECONDS)


def _retry_after_delay(resp, attempt: int) -> float:
    """Honour the Retry-After header (seconds or HTTP date); fall back to backoff."""
    header = resp.headers.get("Retry-After") if getattr(resp, "headers", None) else None
    if header:
        header = header.strip()
        try:
            delay = float(header)
        except ValueError:
            try:
                when = parsedate_to_datetime(header)
                if when.tzinfo is None:
                    when = when.replace(tzinfo=timezone.utc)
                delay = (when - datetime.now(timezone.utc)).total_seconds()
            except (TypeError, ValueError):
                return _backoff_delay(attempt)
        if math.isfinite(delay):
            return min(max(delay, 0.0), MAX_RETRY_AFTER_SECONDS)
    return _backoff_delay(attempt)


def _get_page(session, base_url: str, page: int, sleep=time.sleep) -> dict:
    """GET one page, retrying on 429, 5xx, timeouts, connection errors and bad JSON."""
    last_error = None
    for attempt in range(MAX_RETRIES + 1):
        try:
            resp = session.get(base_url, params={"page": page}, timeout=REQUEST_TIMEOUT)
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_error = exc
            delay = _backoff_delay(attempt)
        else:
            status = resp.status_code
            if status == 200:
                try:
                    body = resp.json()
                except ValueError as exc:
                    last_error = exc
                    delay = _backoff_delay(attempt)
                else:
                    if not isinstance(body, dict):
                        raise ValueError(f"Unexpected response shape for page {page}")
                    return body
            elif status == 429:
                last_error = RuntimeError(f"HTTP 429 (rate limited) on page {page}")
                delay = _retry_after_delay(resp, attempt)
            elif status >= 500:
                last_error = RuntimeError(f"HTTP {status} on page {page}")
                delay = _backoff_delay(attempt)
            else: 
                raise requests.HTTPError(f"HTTP {status} on page {page}", response=resp)

        if attempt < MAX_RETRIES:
            logger.warning("Page %s failed (%s); retry %s/%s in %.1fs",
                           page, last_error, attempt + 1, MAX_RETRIES, delay)
            sleep(delay)
    raise RuntimeError(f"Giving up on page {page} after {MAX_RETRIES + 1} attempts") from last_error


def fetch_all_assets(base_url: str = API_BASE_URL, session=None, sleep=time.sleep) -> list[dict]:
    """Follow the API's pagination until it says there are no more pages."""
    owns_session = session is None
    session = session or requests.Session()
    all_records: list[dict] = []
    seen: set[int] = set()
    page = 1
    try:
        while page is not None:
            if page in seen or len(seen) >= MAX_PAGES:
                logger.warning("Pagination loop or limit hit at page %s; stopping", page)
                break
            seen.add(page)

            body = _get_page(session, base_url, page, sleep=sleep)
            all_records.extend(body.get("data") or [])

            if "next_page" in body:
                next_page = body["next_page"]
            else:  # no explicit pointer: fall back to total_pages
                total = body.get("total_pages")
                next_page = page + 1 if isinstance(total, int) and page < total else None
            page = next_page if isinstance(next_page, int) and not isinstance(next_page, bool) else None
    finally:
        if owns_session:
            session.close()
    return all_records


# Cleaning & security
def _clean_text(value):
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def normalize_risk_score(value):
    """Return an int, or None for null / blank / non-numeric input."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
        try:
            return int(value)
        except ValueError:
            try:
                value = float(value)
            except ValueError:
                return None
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return int(round(value))
    return None


def _scrub_string(text: str) -> str:
    stripped = text.strip()
    # Metadata can hide a JSON document inside a string (e.g. "raw_config").
    if stripped[:1] in ("{", "["):
        try:
            return json.dumps(_scrub(json.loads(stripped)))
        except ValueError:
            pass
    text = EMAIL_RE.sub(REDACTED_EMAIL, text)
    return SECRET_VALUE_RE.sub(REDACTED, text)


def _scrub(value):
    """Recursively redact secrets and emails from parsed JSON-like data."""
    if isinstance(value, dict):
        return {
            key: (REDACTED if value[key] is not None and SENSITIVE_KEY_RE.search(str(key)) else _scrub(value[key]))
            for key in value
        }
    if isinstance(value, list):
        return [_scrub(item) for item in value]
    if isinstance(value, str):
        return _scrub_string(value)
    return value


def clean_record(raw: dict) -> dict:
    asset_id = _clean_text(raw.get("asset_id"))
    tenant_id = _clean_text(raw.get("tenant_id"))
    if not asset_id or not tenant_id:
        raise ValueError(f"record is missing asset_id or tenant_id: {raw.get('asset_id')!r}")

    meta = raw.get("metadata")
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except ValueError:
            meta = None
    if not isinstance(meta, dict):  # null / malformed metadata
        meta = {}
    safe_meta = _scrub(deepcopy(meta))

    return {
        "asset_id": asset_id, "name": _clean_text(raw.get("name")), "tenant_id": tenant_id.lower(),
        "owner_id": _clean_text(raw.get("owner_id")), "provider": _clean_text(raw.get("provider")),
        "risk_score": normalize_risk_score(raw.get("risk_score")),
        "region": _clean_text(safe_meta.get("region")), "raw_metadata": json.dumps(safe_meta, sort_keys=True),
    }


# SQL

UPSERT_SQL = """
    INSERT INTO cloud_assets (asset_id, name, tenant_id, owner_id, provider, risk_score, region, raw_metadata)
    VALUES (:asset_id, :name, :tenant_id, :owner_id, :provider, :risk_score, :region, :raw_metadata)
    ON CONFLICT(asset_id) DO UPDATE SET
        name = excluded.name,
        tenant_id = excluded.tenant_id,
        owner_id = excluded.owner_id,
        provider = excluded.provider,
        risk_score = excluded.risk_score,
        region = excluded.region,
        raw_metadata = excluded.raw_metadata
"""


def save_assets(conn: sqlite3.Connection, records: list[dict]) -> None:
    """Idempotent upsert; when an asset repeats, the latest record wins."""
    with conn:  # one transaction: commit on success, roll back on error
        conn.executemany(UPSERT_SQL, records)


def get_tenant_risk_summary(conn: sqlite3.Connection) -> list[tuple]:
    cur = conn.cursor()
    cur.execute("""
        SELECT a.tenant_id, COALESCE(o.department, 'Unknown') AS department,
               COUNT(a.asset_id), ROUND(AVG(a.risk_score), 2)
        FROM cloud_assets a LEFT JOIN asset_owners o ON a.owner_id = o.owner_id
        GROUP BY a.tenant_id, department ORDER BY a.tenant_id, department
    """)
    return cur.fetchall()


def run_pipeline(db_path: str = DB_PATH, base_url: str = API_BASE_URL) -> None:
    conn = init_db(db_path)
    try:
        records = []
        for raw in fetch_all_assets(base_url):
            try:
                records.append(clean_record(raw))
            except ValueError as exc:
                logger.warning("Skipping bad record: %s", exc)
        save_assets(conn, records)
    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    run_pipeline()
    print("Pipeline finished.")
