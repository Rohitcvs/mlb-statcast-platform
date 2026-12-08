"""A local webhook receiver standing in for Slack or PagerDuty (the alert-sink service).

Prints each alert POSTed to it and keeps the last 200; GET / returns them as JSON, so a demo can check that an
alert really arrived. Standard library only, so it runs on the plain python image.
"""

import json
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RECEIVED: deque = deque(maxlen=200)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802 - http.server's naming
        body = self.rfile.read(int(self.headers.get("Content-Length", 0) or 0))
        try:
            payload = json.loads(body or b"null")
        except ValueError:
            payload = body.decode("utf-8", "replace")
        entry = {"received_at": datetime.now(timezone.utc).isoformat(), "path": self.path, "payload": payload}
        RECEIVED.append(entry)
        print(json.dumps(entry), flush=True)
        self.send_response(204)
        self.end_headers()

    def do_GET(self):  # noqa: N802
        body = json.dumps(list(RECEIVED)).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # the POST handler already prints each alert
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
