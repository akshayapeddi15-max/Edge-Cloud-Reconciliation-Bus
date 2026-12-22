"""Benchmark latency, throughput and failure recovery."""
import os
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from api import Server
from bus.processor import run_worker
from simulator import build_traffic, send


def scenario(name, count=500, workers=4, outage=False, fail_rate=0.0):
    with tempfile.TemporaryDirectory() as tmp:
        server = Server(("127.0.0.1", 0), os.path.join(tmp, "bench.db"))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}"
        stop = threading.Event()
        pool = [threading.Thread(target=run_worker,
                                 args=(server.broker, server.store, stop),
                                 kwargs={"visibility": 2.0, "fail_rate": fail_rate})
                for _ in range(workers)]
        sent = {}

        def timed_send(event):
            sent.setdefault(event["event_id"], time.time())
            send(url, event)

        if not outage:
            for t in pool:
                t.start()
        start = time.time()
        with ThreadPoolExecutor(8) as ex:
            list(ex.map(timed_send, build_traffic(count)))
        if outage:  # workers come back after a backlog has built up
            start = time.time()
            for t in pool:
                t.start()
        while server.broker.depth() and time.time() - start < 120:
            time.sleep(0.05)
        elapsed = time.time() - start
        stop.set()
        for t in pool:
            t.join()
        rows = server.store.query("SELECT event_id, processed_at FROM outcomes")
        lat = sorted((r["processed_at"] - sent[r["event_id"]]) * 1000 for r in rows)
        pct = lambda q: round(lat[int(q * (len(lat) - 1))], 1) if lat else None
        print(f"\n== {name} ==")
        print(f"unique processed: {len(rows)}/{count} in {elapsed:.2f}s "
              f"({len(rows) / elapsed:.0f} events/s)")
        print(f"latency ms: p50={pct(.5)} p95={pct(.95)} p99={pct(.99)}")
        print(server.store.stats())
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    scenario("normal load")
    scenario("recovery after worker outage", outage=True)
    scenario("20% crash injection", fail_rate=0.2)
