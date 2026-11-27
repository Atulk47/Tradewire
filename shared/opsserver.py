# =============================================================================
# shared/opsserver.py  ·  LAYER: shared infrastructure
# WHAT: A tiny health/metrics HTTP server on a background thread, for the
#       services that AREN'T FastAPI (relay, engine, projector, settlement,
#       reconciler). Gives them GET /healthz and GET /metrics without dragging in
#       a whole web framework.
# BULLET: #2 (every service is observable).
# =============================================================================
"""A tiny HTTP ops server for non-FastAPI services (relay, engine, projector).

Serves ``GET /healthz`` and ``GET /metrics`` (Prometheus) from a daemon thread so
every service satisfies the spec's quality bar (§2) without pulling in a web
framework.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest


def start_ops_server(port: int, healthy: Callable[[], bool] = lambda: True) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path.rstrip("/") == "/healthz":
                ok = healthy()
                self._send(200 if ok else 503, b'{"status":"ok"}' if ok else b'{"status":"down"}',
                           "application/json")
            elif self.path == "/metrics":
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            else:
                self._send(404, b"not found", "text/plain")

        def _send(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:  # silence default logging
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server
