"""Ingestion API: POST /events, GET /stats, /outcomes, /state."""
import argparse
import json
import threading
import time
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from bus.backend import open_backend
from bus.processor import process_one
from bus.schema import validate


class Server(ThreadingHTTPServer):
    request_queue_size = 128
    paused = False

    def __init__(self, address, db_path):
        super().__init__(address, Handler)
        self.broker, self.store = open_backend(db_path)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, data):
        body = json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path == "/toggle":
            self.server.paused = not self.server.paused
            return self.reply(200, {"paused": self.server.paused})
        if self.path != "/events":
            return self.reply(404, {"error": "not found"})
        try:
            size = int(self.headers.get("Content-Length", 0))
        except ValueError:
            size = -1
        if not 0 < size <= 65536:
            return self.reply(413, {"error": "body must be 1 byte to 64 KB"})
        raw = self.rfile.read(size).decode("utf-8", "replace")
        try:
            event = json.loads(raw)
            errors = validate(event)
        except (ValueError, RecursionError):
            errors = ["body: invalid JSON"]
        try:
            if errors:
                self.server.store.reject(raw, errors)
                return self.reply(422, {"errors": errors})
            self.server.broker.send(event)
        except Exception:
            return self.reply(503, {"error": "try again"})
        self.reply(202, {"accepted": event["event_id"]})

    def do_GET(self):
        store = self.server.store
        if self.path == "/":
            page = Path(__file__).with_name("dashboard.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
        elif self.path == "/stats":
            self.reply(200, {**store.stats(), "paused": self.server.paused})
        elif self.path == "/outcomes":
            self.reply(200, store.outcomes()[:100])
        elif self.path == "/state":
            self.reply(200, store.state())
        else:
            self.reply(404, {"error": "not found"})


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--db", default="bus.db")
    a = p.parse_args()
    print(f"listening on http://{a.host}:{a.port}")
    server = Server((a.host, a.port), a.db)

    def work():
        while True:
            try:
                if server.paused or not process_one(server.broker, server.store):
                    time.sleep(0.1)
            except Exception as exc:
                print("worker error:", exc)
                time.sleep(0.5)

    threading.Thread(target=work, daemon=True).start()
    server.serve_forever()
