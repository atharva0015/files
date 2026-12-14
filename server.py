"""Stdlib API + console. Every JSON body (success or error) goes through reply() so handover_ref is always present."""
import json, os, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
REF = "NOC-4380"; HERE = os.path.dirname(os.path.abspath(__file__))
def reply(h, payload, code=200):
    body = {"handover_ref": REF}
    body.update(payload if isinstance(payload, dict) else {"data": payload})
    raw = json.dumps(body).encode()
    h.send_response(code); h.send_header("Content-Type", "application/json"); h.send_header("Content-Length", str(len(raw))); h.end_headers(); h.wfile.write(raw)
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        p = self.path.split("?")[0].rstrip("/") or "/"
        try:
            if p == "/":
                for f in ("console/index.html", "index.html"):          # console lives at ./index.html here
                    try: raw = open(f"{HERE}/{f}", "rb").read(); break
                    except FileNotFoundError: continue
                else: return reply(self, {"error": "console page missing: console/index.html or index.html"}, 404)
                self.send_response(200); self.send_header("Content-Type", "text/html; charset=utf-8"); self.end_headers(); return self.wfile.write(raw)
            if not p.startswith("/api/"): return reply(self, {"error": "not found"}, 404)
            R = json.load(open(f"{HERE}/results.json")); k = p[5:]
            m = {"summary": lambda: dict(summary=R["summary"], hourly_gb=R["hourly_gb"]), "incidents": lambda: dict(incidents=R["incidents"]),
                 "sleeping": lambda: dict(sleeping=R["sleeping"]), "heatmap": lambda: dict(heatmap=R["heatmap"]),
                 "profile": lambda: dict(profile=R["profile"]), "health": lambda: dict(status="ok")}
            return reply(self, m[k]()) if k in m else reply(self, {"error": "not found"}, 404)
        except FileNotFoundError: reply(self, {"error": "results.json missing: run pipeline.py first"}, 503)
        except Exception as e: reply(self, {"error": str(e)}, 500)
    def log_message(self, *a): pass
if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    print(f"console on http://localhost:{port}"); ThreadingHTTPServer(("", port), H).serve_forever()
