"""Minimal Alertmanager webhook sink for the T31 firing drill."""
import json, os, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

OUT = os.environ.get("T31_WEBHOOK_DIR", "/out")

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        seq = time.time_ns()
        with open(os.path.join(OUT, f"webhook-{seq}.json"), "wb") as fh:
            fh.write(body)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, fmt, *args):
        sys.stderr.write("webhook " + fmt % args + "\n")

ThreadingHTTPServer(("0.0.0.0", 8099), Handler).serve_forever()
