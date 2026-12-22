"""AWS benchmark. Run on EC2 while api.py is running: python3 aws_bench.py

Stop any separate worker.py first, or the outage test cannot pause processing.
"""
import json
import time
import urllib.request

from bus.aws import AwsBroker, AwsStore
from simulator import build_traffic, send

URL = "http://127.0.0.1:8000"
COUNT = 100


def paused():
    with urllib.request.urlopen(URL + "/stats", timeout=60) as res:
        return json.load(res)["paused"]


def set_paused(value):
    if paused() != value:
        urllib.request.urlopen(urllib.request.Request(URL + "/toggle", method="POST"),
                               timeout=10).close()


def scenario(store, name, outage=False):
    events = build_traffic(COUNT, duplicate=0, malformed=0)
    sent = {}
    set_paused(outage)
    if outage:
        time.sleep(2)  # let any receive already in progress finish
    start = time.time()
    for e in events:
        began = time.time()
        if send(URL, e) == 202:
            sent[e["event_id"]] = began
    if outage:  # the worker returns after a backlog has built up
        start = time.time()
        set_paused(False)
    done = {}
    deadline = time.time() + 180
    while len(done) < len(sent) and time.time() < deadline:
        time.sleep(1)
        done = {r["event_id"]: float(r["processed_at"])
                for r in store.outcomes() if r["event_id"] in sent}
    lines = [f"== {name} ==", f"accepted {len(sent)}/{COUNT}, processed {len(done)}/{len(sent)}"]
    if done:
        lat = sorted((t - sent[i]) * 1000 for i, t in done.items())
        elapsed = max(done.values()) - start
        label = "recovery time" if outage else "total time"
        lines.append(f"{label} {elapsed:.1f} s, {len(done) / elapsed:.1f} events/s")
        lines.append("latency ms: " + " ".join(
            f"p{q}={lat[int(q / 100 * (len(lat) - 1))]:.0f}" for q in (50, 95, 99)))
    return "\n".join(lines)


if __name__ == "__main__":
    store = AwsStore(AwsBroker())
    try:
        for name, outage in (("normal load", False), ("recovery after worker outage", True)):
            report = scenario(store, name, outage)
            print(report, flush=True)
            with open("aws_results.txt", "a") as f:
                f.write(report + "\n")
    finally:
        set_paused(False)
