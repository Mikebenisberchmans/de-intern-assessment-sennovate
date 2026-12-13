# Data Engineer Intern Practical Assessment

**Estimated Effort:** 60–75 minutes (No strict timer — complete at your own pace before the deadline)  
**Stack:** Python 3, requests/httpx, SQLite, pytest

## Setup
1. `pip install -r requirements.txt`
2. Terminal 1: `python mock_api.py`
3. Terminal 2: `python pipeline.py`

## Your Mission
1. **API Collector (`fetch_all_assets`):** Dynamically paginate all pages; handle `429` (respect `Retry-After`) and `500` errors with retries/timeouts.
2. **Data Cleaning & Security (`clean_record`):** Inspect the raw API JSON—find and fix all data quality and PII/secret issues before saving to DB. Normalize `tenant_id` casing and handle null/string `risk_score`.
3. **Idempotent SQL (`init_db`, `save_assets`, `get_tenant_risk_summary`):** Running `pipeline.py` twice must keep 4 unique rows (`ON CONFLICT DO UPDATE`). Use parameterized queries and fix the SQL `JOIN`.
4. **Tests (`tests/test_pipeline.py`):** Add at least 3 `pytest` tests for PII scrubbing, idempotency, and edge cases.

## Submission
1. Push your fixes to your **Public** GitHub repository and ensure **GitHub Actions** passes (green checkmark).
2. Submit your Repo URL + a **3–5 minute unedited screen recording** (Loom or Google Drive) showing:
   - Running `python pipeline.py` twice and verifying `assets.db` stays at 4 rows.
   - Running `python -m pytest -v` with all tests passing.
   - Explaining one undocumented data or security issue you discovered and how you fixed it.
