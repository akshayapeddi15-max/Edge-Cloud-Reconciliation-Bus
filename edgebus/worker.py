import argparse
import threading

from bus.backend import open_backend
from bus.processor import run_worker

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--db", default="bus.db")
    p.add_argument("--fail-rate", type=float, default=0.0)
    a = p.parse_args()
    print("worker running, Ctrl+C to stop")
    try:
        broker, store = open_backend(a.db)
        run_worker(broker, store, threading.Event(), fail_rate=a.fail_rate)
    except KeyboardInterrupt:
        pass
