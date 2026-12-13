import json
from copy import deepcopy

import pytest
import requests

import pipeline
from mock_api import PAGES
from pipeline import (
    clean_record, fetch_all_assets, get_tenant_risk_summary, init_db,
    normalize_risk_score, run_pipeline, save_assets,
)

SENSITIVE = ["sk-live-", "998877665544", "alice.admin@acme.com", "bob.ops@beta.io", "tok_secret_xyz123"]


# ---------------------------------------------------------------- helpers
class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body
        self.headers = headers or {}

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


class FakeSession:
    """Plays back a scripted list of responses/exceptions, one per GET."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append(params["page"])
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def all_raw_records():
    return [r for page in sorted(PAGES) for r in deepcopy(PAGES[page]["data"])]


def page_body(page, total, records):
    return {"page": page, "total_pages": total, "next_page": page + 1 if page < total else None, "data": records}


# ------------------------------------------------------------------ DB
def test_db_initializes_owners(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))
    assert conn.execute("SELECT COUNT(*) FROM asset_owners").fetchone()[0] == 3
    conn.close()


def test_init_db_replaces_legacy_table_without_primary_key(tmp_path):
    path = str(tmp_path / "legacy.db")
    import sqlite3
    old = sqlite3.connect(path)
    old.execute("CREATE TABLE cloud_assets (asset_id TEXT, name TEXT, tenant_id TEXT, owner_id TEXT, provider TEXT, risk_score INTEGER, region TEXT, raw_metadata TEXT)")
    old.execute("INSERT INTO cloud_assets VALUES ('ast-1','n','t','o','AWS',1,'r','sk-live-leak')")
    old.commit()
    old.close()

    conn = init_db(path)
    save_assets(conn, [clean_record(r) for r in all_raw_records()])
    assert conn.execute("SELECT COUNT(*) FROM cloud_assets").fetchone()[0] == 4
    assert conn.execute("SELECT COUNT(*) FROM cloud_assets WHERE asset_id='ast-1'").fetchone()[0] == 0
    conn.close()


# ----------------------------------------------------- PII / secret scrubbing
def test_clean_record_scrubs_pii_and_secrets():
    for raw in all_raw_records():
        before = deepcopy(raw)
        cleaned = clean_record(raw)
        blob = json.dumps(cleaned)
        for needle in SENSITIVE:
            assert needle not in blob
        assert raw == before, "clean_record must not mutate its input"


def test_clean_record_scrubs_secret_nested_in_json_string_and_keeps_safe_fields():
    raw = all_raw_records()[3]  # ast-103: secret lives inside a JSON string
    cleaned = clean_record(raw)
    meta = json.loads(cleaned["raw_metadata"])
    assert cleaned["region"] == "eastus"
    assert "gpt-4" in meta["raw_config"]
    assert "tok_secret_xyz123" not in cleaned["raw_metadata"]


def test_clean_record_scrubs_secret_values_under_innocent_keys():
    raw = {"asset_id": "x", "tenant_id": "T", "metadata": {"notes": "ping carol@x.org, key sk-live-abc123"}}
    cleaned = clean_record(raw)
    assert "carol@x.org" not in cleaned["raw_metadata"]
    assert "sk-live-abc123" not in cleaned["raw_metadata"]


# ------------------------------------------------------- normalization / edges
def test_clean_record_normalizes_tenant_and_risk_score():
    raw = all_raw_records()
    assert clean_record(raw[0])["tenant_id"] == "tenant_a"
    assert clean_record(raw[0])["risk_score"] == 85
    assert clean_record(raw[1])["risk_score"] == 42   # "42" -> 42
    assert clean_record(raw[3])["risk_score"] is None  # None stays NULL


@pytest.mark.parametrize("value, expected", [
    (None, None), ("", None), ("  ", None), ("abc", None), ("42", 42), (" 7 ", 7),
    ("42.6", 43), (55, 55), (55.4, 55), (True, None), (float("nan"), None), (float("inf"), None),
])
def test_normalize_risk_score(value, expected):
    assert normalize_risk_score(value) == expected


def test_clean_record_handles_null_or_malformed_metadata():
    base = {"asset_id": "a", "tenant_id": " Tenant_X ", "owner_id": "own-1", "provider": "AWS", "name": "n", "risk_score": 1}
    for meta in (None, "not json", [], 5):
        cleaned = clean_record({**base, "metadata": meta})
        assert cleaned["region"] is None
        assert cleaned["raw_metadata"] == "{}"
        assert cleaned["tenant_id"] == "tenant_x"
    assert clean_record({k: v for k, v in base.items()})["raw_metadata"] == "{}"  # metadata key absent


def test_clean_record_requires_identifiers():
    with pytest.raises(ValueError):
        clean_record({"tenant_id": "t", "metadata": None})
    with pytest.raises(ValueError):
        clean_record({"asset_id": "a", "tenant_id": "  ", "metadata": None})


# ----------------------------------------------------------- idempotent SQL
def test_save_assets_is_idempotent_and_latest_record_wins(tmp_path):
    conn = init_db(str(tmp_path / "t.db"))
    records = [clean_record(r) for r in all_raw_records()]  # ast-101 appears twice (85 then 92)
    for _ in range(3):
        save_assets(conn, records)
    assert conn.execute("SELECT COUNT(*) FROM cloud_assets").fetchone()[0] == 4
    assert conn.execute("SELECT risk_score, tenant_id FROM cloud_assets WHERE asset_id='ast-101'").fetchone() == (92, "tenant_a")
    conn.close()


def test_save_assets_is_parameterized(tmp_path):
    conn = init_db(str(tmp_path / "t.db"))
    nasty = {"asset_id": "a'); DROP TABLE cloud_assets;--", "name": "O'Brien's \"bucket\"", "tenant_id": "t",
             "owner_id": "own-1", "provider": "AWS", "risk_score": 1, "region": "r", "raw_metadata": "{}"}
    save_assets(conn, [nasty])
    assert conn.execute("SELECT name FROM cloud_assets").fetchone()[0] == "O'Brien's \"bucket\""
    conn.close()


def test_tenant_risk_summary_joins_on_owner_id(tmp_path):
    conn = init_db(str(tmp_path / "t.db"))
    save_assets(conn, [clean_record(r) for r in all_raw_records()])
    assert get_tenant_risk_summary(conn) == [
        ("tenant_a", "Data Platform", 1, 42.0),
        ("tenant_a", "Security", 1, 92.0),
        ("tenant_b", "AI Engineering", 1, None),
        ("tenant_b", "Data Platform", 1, 60.0),
    ]
    conn.close()


def test_tenant_risk_summary_keeps_assets_with_unknown_owner(tmp_path):
    conn = init_db(str(tmp_path / "t.db"))
    rec = clean_record({"asset_id": "z", "tenant_id": "T", "owner_id": "own-999", "risk_score": 10, "metadata": None})
    save_assets(conn, [rec])
    assert get_tenant_risk_summary(conn) == [("t", "Unknown", 1, 10.0)]
    conn.close()


def test_run_pipeline_twice_keeps_four_rows_and_no_secrets(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "fetch_all_assets", lambda base_url=None: all_raw_records())
    db = str(tmp_path / "assets.db")
    run_pipeline(db)
    run_pipeline(db)
    conn = init_db(db)
    assert conn.execute("SELECT COUNT(*) FROM cloud_assets").fetchone()[0] == 4
    blob = " ".join(r[0] for r in conn.execute("SELECT raw_metadata FROM cloud_assets"))
    assert not any(s in blob for s in SENSITIVE)
    conn.close()


def test_run_pipeline_skips_bad_records(tmp_path, monkeypatch):
    bad = [{"tenant_id": "t"}] + all_raw_records()
    monkeypatch.setattr(pipeline, "fetch_all_assets", lambda base_url=None: bad)
    db = str(tmp_path / "assets.db")
    run_pipeline(db)
    conn = init_db(db)
    assert conn.execute("SELECT COUNT(*) FROM cloud_assets").fetchone()[0] == 4
    conn.close()


# --------------------------------------------------------------- collector
def test_fetch_all_assets_paginates_dynamically():
    # Five pages: proves the page count is not hard-coded.
    session = FakeSession([FakeResponse(200, page_body(p, 5, [{"asset_id": f"a{p}"}])) for p in range(1, 6)])
    records = fetch_all_assets("http://x", session=session, sleep=lambda s: None)
    assert [r["asset_id"] for r in records] == ["a1", "a2", "a3", "a4", "a5"]
    assert session.calls == [1, 2, 3, 4, 5]


def test_fetch_all_assets_stops_on_pagination_loop():
    body = {"page": 1, "total_pages": 1, "next_page": 1, "data": [{"asset_id": "a"}]}
    session = FakeSession([FakeResponse(200, body)] * 3)
    assert len(fetch_all_assets("http://x", session=session, sleep=lambda s: None)) == 1


def test_fetch_respects_retry_after_on_429_and_retries_500():
    sleeps = []
    session = FakeSession([
        FakeResponse(200, page_body(1, 3, [{"asset_id": "a1"}])),
        FakeResponse(429, headers={"Retry-After": "1"}),
        FakeResponse(200, page_body(2, 3, [{"asset_id": "a2"}])),
        FakeResponse(500),
        FakeResponse(200, page_body(3, 3, [{"asset_id": "a3"}])),
    ])
    records = fetch_all_assets("http://x", session=session, sleep=sleeps.append)
    assert [r["asset_id"] for r in records] == ["a1", "a2", "a3"]
    assert sleeps[0] == 1.0          # Retry-After honoured exactly
    assert len(sleeps) == 2          # one wait per failed attempt


def test_fetch_retries_timeouts_connection_errors_and_bad_json():
    session = FakeSession([
        requests.Timeout(), requests.ConnectionError(), FakeResponse(200, ValueError("bad json")),
        FakeResponse(200, page_body(1, 1, [{"asset_id": "a1"}])),
    ])
    sleeps = []
    assert len(fetch_all_assets("http://x", session=session, sleep=sleeps.append)) == 1
    assert len(sleeps) == 3


def test_fetch_gives_up_after_max_retries():
    session = FakeSession([FakeResponse(500)] * (pipeline.MAX_RETRIES + 1))
    with pytest.raises(RuntimeError):
        fetch_all_assets("http://x", session=session, sleep=lambda s: None)
    assert len(session.calls) == pipeline.MAX_RETRIES + 1


def test_fetch_does_not_retry_client_errors():
    session = FakeSession([FakeResponse(404)])
    with pytest.raises(requests.HTTPError):
        fetch_all_assets("http://x", session=session, sleep=lambda s: None)
    assert session.calls == [1]


def test_retry_after_is_capped_and_bad_values_fall_back():
    assert pipeline._retry_after_delay(FakeResponse(429, headers={"Retry-After": "99999"}), 0) == pipeline.MAX_RETRY_AFTER_SECONDS
    assert pipeline._retry_after_delay(FakeResponse(429, headers={"Retry-After": "garbage"}), 1) == pipeline._backoff_delay(1)
    assert pipeline._retry_after_delay(FakeResponse(429), 0) == pipeline._backoff_delay(0)
