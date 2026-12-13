from pipeline import init_db

def test_db_initializes_owners(tmp_path):
    conn = init_db(str(tmp_path / "test.db"))
    assert conn.execute("SELECT COUNT(*) FROM asset_owners").fetchone()[0] == 3
    conn.close()
