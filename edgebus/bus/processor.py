"""Routing, handlers and the worker loop."""
import logging
import random
import time
from datetime import datetime

DELAY_THRESHOLD = 60  # seconds
MAX_RECEIVES = 5


def latest_value(event, last_seq, data):
    """Order-sensitive: an older event must not overwrite newer state."""
    if event["sequence"] <= last_seq:
        return "STALE", data
    return "APPLIED", event["payload"]


def count_alert(event, last_seq, data):
    """Order-independent: every unique alert counts, even when late."""
    code = event["payload"]["code"]
    data[code] = data.get(code, 0) + 1
    return "APPLIED", data


ROUTES = {"telemetry": latest_value, "heartbeat": latest_value, "alert": count_alert}


def process_one(broker, store, visibility=5.0, fail_rate=0.0):
    msg = broker.receive(visibility)
    if not msg:
        return False
    event = msg["body"]
    try:
        if random.random() < fail_rate:
            raise RuntimeError("injected crash before commit")
        occurred = datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00"))
        delayed = time.time() - occurred.timestamp() > DELAY_THRESHOLD
        store.apply(event, ROUTES[event["event_type"]], delayed)
        if random.random() < fail_rate:
            raise RuntimeError("injected crash after commit, before ack")
        broker.delete(msg)
    except Exception as exc:  # message reappears after the visibility timeout
        logging.debug("processing failed: %s", exc)
        if msg["receives"] >= MAX_RECEIVES:
            store.fail(event)
            broker.dead_letter(msg, str(exc))
    return True


def run_worker(broker, store, stop, **options):
    while not stop.is_set():
        try:
            if not process_one(broker, store, **options):
                stop.wait(0.02)
        except Exception:
            logging.exception("worker error")
            stop.wait(0.5)
