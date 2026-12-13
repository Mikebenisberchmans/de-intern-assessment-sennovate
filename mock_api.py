import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

REQUEST_STATE = {"page_2_hits": 0, "page_3_hits": 0}
PAGES = {
    1: {"page": 1, "total_pages": 3, "next_page": 2, "data": [
        {"asset_id": "ast-101", "name": "prod-ml-bucket", "tenant_id": "Tenant_A", "owner_id": "own-1", "provider": "AWS", "risk_score": 85,
         "metadata": {"region": "us-east-1", "api_key": "sk-live-998877665544", "contact_email": "alice.admin@acme.com"}},
        {"asset_id": "ast-102", "name": "dev-vector-db", "tenant_id": "tenant_a", "owner_id": "own-2", "provider": "GCP", "risk_score": "42", "metadata": None},
    ]},
    2: {"page": 2, "total_pages": 3, "next_page": 3, "data": [
        {"asset_id": "ast-101", "name": "prod-ml-bucket", "tenant_id": "tenant_a", "owner_id": "own-1", "provider": "AWS", "risk_score": 92,
         "metadata": {"region": "us-east-1", "api_key": "sk-live-998877665544", "contact_email": "alice.admin@acme.com"}},
        {"asset_id": "ast-103", "name": "shadow-llm-endpoint", "tenant_id": "Tenant_B", "owner_id": "own-3", "provider": "Azure", "risk_score": None,
         "metadata": {"region": "eastus", "raw_config": '{"model": "gpt-4", "secret_token": "tok_secret_xyz123"}'}},
    ]},
    3: {"page": 3, "total_pages": 3, "next_page": None, "data": [
        {"asset_id": "ast-104", "name": "analytics-warehouse", "tenant_id": "tenant_b", "owner_id": "own-2", "provider": "GCP", "risk_score": 60,
         "metadata": {"region": "asia-south1", "contact_email": "bob.ops@beta.io"}},
    ]},
}

class FlakyAssetHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args): return
    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path != "/api/v1/assets":
            self.send_response(404); self.end_headers(); return
        page = int(parse_qs(parsed.query).get("page", ["1"])[0])
        if page == 2:
            REQUEST_STATE["page_2_hits"] += 1
            if REQUEST_STATE["page_2_hits"] % 2 == 1:
                self.send_response(429); self.send_header("Retry-After", "1"); self.end_headers()
                self.wfile.write(b'{"error": "rate_limited"}'); return
        if page == 3:
            REQUEST_STATE["page_3_hits"] += 1
            if REQUEST_STATE["page_3_hits"] % 2 == 1:
                self.send_response(500); self.end_headers()
                self.wfile.write(b'{"error": "temporary_server_error"}'); return
        payload = PAGES.get(page)
        if not payload:
            self.send_response(404); self.end_headers(); return
        self.send_response(200); self.send_header("Content-Type", "application/json"); self.end_headers()
        self.wfile.write(json.dumps(payload).encode("utf-8"))

if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 8000), FlakyAssetHandler).serve_forever()
