"""Simulated edge devices: duplicates, shuffling, delays, bad payloads, retries."""
import argparse
import json
import random
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone


def make_event(device, seq):
    kind = random.choice(["telemetry", "heartbeat", "alert"])
    payload = {
        "telemetry": {"temperature": round(random.uniform(20, 40), 1),
                      "humidity": random.randint(30, 80)},
        "heartbeat": {"status": "ok"},
        "alert": {"code": "OVERHEAT", "severity": random.randint(1, 5)},
    }[kind]
    age = 300 if random.random() < 0.05 else 0  # 5% delayed
    return {"schema_version": "2.0", "site": "site-a", "event_id": str(uuid.uuid4()),
            "device_id": device, "event_type": kind, "sequence": seq,
            "occurred_at": (datetime.now(timezone.utc) - timedelta(seconds=age)).isoformat(),
            "payload": payload}


def build_traffic(count, devices=5, duplicate=0.1, malformed=0.05):
    events = [make_event(f"edge-{i % devices}", i // devices) for i in range(count)]
    events += [e for e in events if random.random() < duplicate]
    events += [{**make_event("edge-bad", i), "payload": {}}
               for i in range(int(count * malformed))]
    for i in range(0, len(events), 20):  # local reordering
        chunk = events[i:i + 20]
        random.shuffle(chunk)
        events[i:i + 20] = chunk
    return events


def send(url, event, retries=5):
    data = json.dumps(event).encode()
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url + "/events", data,
                                         {"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as res:
                return res.status
        except urllib.error.HTTPError as e:
            if e.code < 500:
                return e.code  # invalid data: retrying cannot help
        except OSError:
            pass
        time.sleep(0.2 * 2 ** attempt + random.random() * 0.1)
    return None


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://127.0.0.1:8000")
    p.add_argument("--count", type=int, default=200)
    a = p.parse_args()
    results = [send(a.url, e) for e in build_traffic(a.count)]
    print({str(code): results.count(code) for code in set(results)})
