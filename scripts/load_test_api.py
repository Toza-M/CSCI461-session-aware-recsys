"""Load test of GET /recommendations (owner: Member 4). Standard library only.

For each number of parallel clients (--clients, default 1 10 50) and each case
  found    = a session that exists in Redis (source "session")
  popular  = an unknown session id (source "popular", the fallback)
the clients send requests back to back for --seconds (default 30). Each client is one thread with
one keep-alive HTTP connection. Every answer is checked (HTTP 200 and the expected source).
Reports requests/s and p50/p95/p99/max latency in ms -> evaluation/results/api_latency.csv.

Note: the load generator runs on the same laptop as the API, so it competes for CPU with it.

Usage (from the project folder; API and Redis running; pip install redis):
  python scripts/load_test_api.py
  python scripts/load_test_api.py --clients 1 10 --seconds 10      # quick check
"""
import argparse
import csv
import http.client
import json
import math
import os
import sys
import threading
import time
from urllib.parse import urlparse

import redis

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RESULTS = os.path.join(ROOT, "evaluation", "results")
UNKNOWN_SESSION = "00000000-0000-0000-0000-000000000000"


def percentile(sorted_values, p):
    """Nearest-rank percentile (same rule as scripts/measure_delay.py)."""
    if not sorted_values:
        return None
    return sorted_values[max(1, math.ceil(p / 100.0 * len(sorted_values))) - 1]


def client(host, port, path, expected_source, deadline, latencies, errors):
    conn = http.client.HTTPConnection(host, port, timeout=5)
    while time.perf_counter() < deadline:
        start = time.perf_counter()
        try:
            conn.request("GET", path)
            resp = conn.getresponse()
            body = resp.read()
            ms = (time.perf_counter() - start) * 1000
            if resp.status == 200 and json.loads(body)["source"] == expected_source:
                latencies.append(ms)
            else:
                errors.append("HTTP %d" % resp.status)
        except (OSError, http.client.HTTPException, ValueError) as exc:
            errors.append(exc.__class__.__name__)
            conn.close()
            conn = http.client.HTTPConnection(host, port, timeout=5)
    conn.close()


def run(host, port, path, expected_source, clients, seconds):
    latencies, errors = [], []      # list.append is thread-safe in CPython
    deadline = time.perf_counter() + seconds
    threads = [threading.Thread(target=client, args=(host, port, path, expected_source, deadline, latencies, errors))
               for _ in range(clients)]
    start = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start
    latencies.sort()
    return {
        "requests": len(latencies), "errors": len(errors),
        "rps": round(len(latencies) / elapsed, 1),
        "p50_ms": round(percentile(latencies, 50), 2) if latencies else None,
        "p95_ms": round(percentile(latencies, 95), 2) if latencies else None,
        "p99_ms": round(percentile(latencies, 99), 2) if latencies else None,
        "max_ms": round(latencies[-1], 2) if latencies else None,
    }


def pick_session(r):
    """One existing rec:session:* id that is not a FAKE one (SCAN, never KEYS *)."""
    for key in r.scan_iter("rec:session:*", count=1000):
        sid = key.split(":", 2)[2]
        if not sid.startswith("fake-") and r.ttl(key) > 600:   # still valid for the whole test
            return sid
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api", default="http://127.0.0.1:8000")
    ap.add_argument("--clients", nargs="+", type=int, default=[1, 10, 50])
    ap.add_argument("--seconds", type=float, default=30)
    ap.add_argument("--session", help="session id for the 'found' case (default: one from Redis)")
    ap.add_argument("--redis-host", default=os.getenv("REDIS_HOST", "127.0.0.1"))
    ap.add_argument("--redis-port", type=int, default=int(os.getenv("REDIS_PORT", "6379")))
    args = ap.parse_args()

    url = urlparse(args.api)
    session = args.session or pick_session(redis.Redis(host=args.redis_host, port=args.redis_port,
                                                       decode_responses=True))
    if not session:
        print("No real rec:session:* key with enough TTL in Redis: replay some events first, or pass --session")
        return 1
    cases = [("found", "/recommendations/%s?k=10" % session, "session"),
             ("popular", "/recommendations/%s?k=10" % UNKNOWN_SESSION, "popular")]
    rows = []
    for clients in args.clients:
        for case, path, source in cases:
            m = run(url.hostname, url.port or 80, path, source, clients, args.seconds)
            row = {"case": case, "clients": clients, "seconds": args.seconds, **m}
            rows.append(row)
            print("%-8s clients=%-3d %7.1f req/s  p50 %s  p95 %s  p99 %s  max %s ms  (%d ok, %d errors)"
                  % (case, clients, m["rps"], m["p50_ms"], m["p95_ms"], m["p99_ms"], m["max_ms"],
                     m["requests"], m["errors"]), flush=True)
    os.makedirs(RESULTS, exist_ok=True)
    out = os.path.join(RESULTS, "api_latency.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print("written", out, "(found session: %s)" % session)
    return 0


if __name__ == "__main__":
    sys.exit(main())
