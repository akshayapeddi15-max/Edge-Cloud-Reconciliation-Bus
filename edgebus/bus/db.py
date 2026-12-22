"""SQLite stand-ins: Broker (-> SQS) and Store (-> DynamoDB)."""
import json
import sqlite3
import time
import uuid
from contextlib import contextmanager

TABLES = """
CREATE TABLE IF NOT EXISTS queue(id INTEGER PRIMARY KEY, body TEXT, visible_at REAL,
  receives INTEGER DEFAULT 0, receipt TEXT);
CREATE TABLE IF NOT EXISTS dlq(id INTEGER PRIMARY KEY, body TEXT, error TEXT);
CREATE TABLE IF NOT EXISTS outcomes(event_id TEXT PRIMARY KEY, device_id TEXT,
  event_type TEXT, sequence INTEGER, status TEXT, delayed INTEGER,
  duplicates INTEGER DEFAULT 0, body TEXT, processed_at REAL);
CREATE TABLE IF NOT EXISTS state(device_id TEXT, event_type TEXT, last_seq INTEGER,
  data TEXT, PRIMARY KEY(device_id, event_type));
CREATE TABLE IF NOT EXISTS rejected(id INTEGER PRIMARY KEY, body TEXT, errors TEXT, at REAL);
"""


class Database:
    def __init__(self, path):
        self.path = path
        conn = sqlite3.connect(path, timeout=30)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(TABLES)
        conn.close()

    @contextmanager
    def tx(self):
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        finally:
            conn.close()  # closing rolls back anything uncommitted


class Broker(Database):
    def send(self, body):
        with self.tx() as c:
            c.execute("INSERT INTO queue(body, visible_at) VALUES(?,?)",
                      (json.dumps(body), time.time()))

    def receive(self, visibility=5.0):
        with self.tx() as c:
            row = c.execute("SELECT id, body, receives FROM queue WHERE visible_at<=? "
                            "ORDER BY visible_at LIMIT 1", (time.time(),)).fetchone()
            if not row:
                return None
            receipt = uuid.uuid4().hex
            c.execute("UPDATE queue SET visible_at=?, receives=receives+1, receipt=? "
                      "WHERE id=?", (time.time() + visibility, receipt, row[0]))
        return {"id": row[0], "body": json.loads(row[1]),
                "receives": row[2] + 1, "receipt": receipt}

    def delete(self, msg):
        with self.tx() as c:
            c.execute("DELETE FROM queue WHERE id=? AND receipt=?",
                      (msg["id"], msg["receipt"]))

    def dead_letter(self, msg, error):
        with self.tx() as c:
            c.execute("INSERT INTO dlq(body, error) VALUES(?,?)",
                      (json.dumps(msg["body"]), error))
            c.execute("DELETE FROM queue WHERE id=?", (msg["id"],))

    def depth(self):
        with self.tx() as c:
            return c.execute("SELECT COUNT(*) FROM queue").fetchone()[0]


class Store(Database):
    def reject(self, raw, errors):
        with self.tx() as c:
            c.execute("INSERT INTO rejected(body, errors, at) VALUES(?,?,?)",
                      (raw, json.dumps(errors), time.time()))

    def apply(self, event, handler, delayed):
        """Dedup, state change and audit record commit atomically."""
        with self.tx() as c:
            if c.execute("SELECT 1 FROM outcomes WHERE event_id=?",
                         (event["event_id"],)).fetchone():
                c.execute("UPDATE outcomes SET duplicates=duplicates+1 WHERE event_id=?",
                          (event["event_id"],))
                return "DUPLICATE"
            key = (event["device_id"], event["event_type"])
            row = c.execute("SELECT last_seq, data FROM state WHERE device_id=? "
                            "AND event_type=?", key).fetchone()
            last, data = (row[0], json.loads(row[1])) if row else (-1, {})
            status, data = handler(event, last, data)
            if status == "APPLIED":
                c.execute("INSERT OR REPLACE INTO state VALUES(?,?,?,?)",
                          (*key, max(last, event["sequence"]), json.dumps(data)))
            self._record(c, event, status, delayed)
            return status

    def fail(self, event):
        with self.tx() as c:
            self._record(c, event, "FAILED", False)

    def _record(self, c, e, status, delayed):
        c.execute("INSERT OR IGNORE INTO outcomes(event_id, device_id, event_type, "
                  "sequence, status, delayed, body, processed_at) VALUES(?,?,?,?,?,?,?,?)",
                  (e["event_id"], e["device_id"], e["event_type"], e["sequence"],
                   status, int(delayed), json.dumps(e), time.time()))

    def query(self, sql, args=()):
        with self.tx() as c:
            cur = c.execute(sql, args)
            names = [d[0] for d in cur.description]
            return [dict(zip(names, r)) for r in cur.fetchall()]

    def outcomes(self):
        return self.query("SELECT * FROM outcomes ORDER BY processed_at DESC LIMIT 100")

    def state(self):
        return self.query("SELECT * FROM state")

    def stats(self):
        one = lambda sql: self.query(sql)[0]["n"]
        return {
            "outcomes": {r["status"]: r["n"] for r in self.query(
                "SELECT status, COUNT(*) n FROM outcomes GROUP BY status")},
            "duplicates": one("SELECT COALESCE(SUM(duplicates),0) n FROM outcomes"),
            "delayed": one("SELECT COALESCE(SUM(delayed),0) n FROM outcomes"),
            "rejected": one("SELECT COUNT(*) n FROM rejected"),
            "queued": one("SELECT COUNT(*) n FROM queue"),
            "dead_lettered": one("SELECT COUNT(*) n FROM dlq"),
        }
