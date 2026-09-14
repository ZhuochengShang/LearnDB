#!/usr/bin/env python3
"""Serve the learning monitor and run one fixed local example at a time."""

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "results" / "monitor"


class Monitor:
    def __init__(self):
        self.process = None
        self.report = {
            "version": 1, "status": "idle", "events": [], "duration_ms": 0,
            "started_unix_ms": None, "sql": "", "query_id": 1,
        }

    def active(self):
        return self.process is not None and self.process.poll() is None

    def start(self):
        if self.active():
            return False
        OUTPUT.mkdir(parents=True, exist_ok=True)
        self.report = {
            "version": 1, "run_id": uuid4().hex, "status": "starting",
            "events": [], "duration_ms": 0, "query_id": 1, "sql": "",
            "started_unix_ms": int(time.time() * 1000),
        }
        environment = dict(os.environ, LEARNDB_MONITOR_RUN_ID=self.report["run_id"])
        try:
            with (OUTPUT / "live.log").open("w") as log:
                self.process = subprocess.Popen(
                    [str(ROOT / "lab"), "monitor"], cwd=ROOT, env=environment,
                    stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                )
        except OSError as error:
            self.process = None
            self.report.update(status="failed", error=str(error))
        return True

    def state(self):
        active = self.active()
        if self.process is not None:
            try:
                snapshot = json.loads((OUTPUT / "state.json").read_text())
                if snapshot.get("run_id") == self.report.get("run_id"):
                    self.report = snapshot
            except (OSError, ValueError):
                pass
            if not active and (
                self.process.returncode != 0 or self.report["status"] != "completed"
            ):
                self.report["status"] = "failed"
                if not self.report.get("error"):
                    try:
                        with (OUTPUT / "live.log").open("rb") as log:
                            log.seek(0, 2)
                            log.seek(max(0, log.tell() - 4000))
                            tail = log.read().decode("utf-8", errors="replace")
                    except OSError:
                        tail = "No process log available."
                    self.report["error"] = "Run ended without a successful report.\n" + tail
        return {"active": active, "report": self.report}

    def close(self):
        if self.active():
            os.killpg(self.process.pid, signal.SIGTERM)
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait()


def serve(port):
    monitor = Monitor()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def respond(self, content, content_type, status=200):
            if isinstance(content, str):
                content = content.encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.end_headers()
            self.wfile.write(content)

        def do_GET(self):
            if self.headers.get("Host") != authority:
                return self.respond("Invalid host", "text/plain", 403)
            if self.path == "/":
                report = dict(monitor.state()["report"], live=True)
                payload = json.dumps(report).replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
                page = (ROOT / "monitor" / "report.html").read_text()
                self.respond(page.replace("__REPORT_JSON__", payload), "text/html; charset=utf-8")
            elif self.path == "/api/state":
                self.respond(json.dumps(monitor.state()), "application/json")
            elif self.path in ("/report.html", "/log"):
                name = "index.html" if self.path == "/report.html" else "live.log"
                content_type = "text/html; charset=utf-8" if name.endswith("html") else "text/plain; charset=utf-8"
                try:
                    self.respond((OUTPUT / name).read_bytes(), content_type)
                except FileNotFoundError:
                    self.respond("Run a query first.", "text/plain", 404)
            else:
                self.respond("Not found", "text/plain", 404)

        def do_POST(self):
            # Only this page can start the fixed example; no shell or SQL input.
            if (self.headers.get("Host") != authority
                or self.headers.get("Origin") != "http://" + authority
                or self.headers.get("X-LearnDB-Action") != "run"):
                return self.respond("Invalid request origin", "text/plain", 403)
            if self.path != "/api/run":
                return self.respond("Not found", "text/plain", 404)
            started = monitor.start()
            self.respond(json.dumps(monitor.state()), "application/json", 202 if started else 409)

    server = HTTPServer(("127.0.0.1", port), Handler)
    authority = "127.0.0.1:" + str(server.server_port)
    print(f"LearnDB live monitor: http://{authority}", flush=True)
    print("Open the URL and click Run query. Press Ctrl+C to stop.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping the live monitor.", flush=True)
    finally:
        monitor.close()
        server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    try:
        serve(args.port)
    except OSError as error:
        parser.exit(1, f"Cannot start live monitor: {error}\n")
