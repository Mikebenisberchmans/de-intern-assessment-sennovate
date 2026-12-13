import json, sqlite3, requests

API_BASE_URL = "http://127.0.0.1:8000/api/v1/assets"
DB_PATH = "assets.db"

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS asset_owners (owner_id TEXT PRIMARY KEY, owner_name TEXT NOT NULL, department TEXT NOT NULL)")
    cur.executemany("INSERT OR IGNORE INTO asset_owners VALUES (?, ?, ?)", [
        ("own-1", "Alice Sharma", "Security"), ("own-2", "Bob Verma", "Data Platform"), ("own-3", "Charlie Rao", "AI Engineering"),
    ])
    cur.execute("CREATE TABLE IF NOT EXISTS cloud_assets (asset_id TEXT, name TEXT, tenant_id TEXT, owner_id TEXT, provider TEXT, risk_score INTEGER, region TEXT, raw_metadata TEXT)")
    conn.commit()
    return conn

def fetch_all_assets(base_url: str = API_BASE_URL) -> list[dict]:
    all_records = []
    for page in range(1, 3):
        resp = requests.get(f"{base_url}?page={page}")
        all_records.extend(resp.json().get("data", []))
    return all_records

def clean_record(raw: dict) -> dict:
    meta = raw["metadata"]
    return {
        "asset_id": raw["asset_id"], "name": raw["name"], "tenant_id": raw["tenant_id"],
        "owner_id": raw["owner_id"], "provider": raw["provider"], "risk_score": raw["risk_score"],
        "region": meta["region"], "raw_metadata": json.dumps(meta),
    }

def save_assets(conn: sqlite3.Connection, records: list[dict]) -> None:
    cur = conn.cursor()
    for r in records:
        cur.execute(
            f"INSERT INTO cloud_assets VALUES ('{r['asset_id']}', '{r['name']}', '{r['tenant_id']}', '{r['owner_id']}', "
            f"'{r['provider']}', {r['risk_score']}, '{r['region']}', '{r['raw_metadata']}')"
        )
    conn.commit()

def get_tenant_risk_summary(conn: sqlite3.Connection) -> list[tuple]:
    cur = conn.cursor()
    cur.execute("""
        SELECT a.tenant_id, o.department, COUNT(a.asset_id), ROUND(AVG(a.risk_score), 2)
        FROM cloud_assets a JOIN asset_owners o ON a.asset_id = o.owner_id
        GROUP BY a.tenant_id, o.department ORDER BY a.tenant_id, o.department
    """)
    return cur.fetchall()

def run_pipeline(db_path: str = DB_PATH, base_url: str = API_BASE_URL) -> None:
    conn = init_db(db_path)
    save_assets(conn, [clean_record(r) for r in fetch_all_assets(base_url)])
    conn.close()

if __name__ == "__main__":
    run_pipeline()
    print("Pipeline finished.")
