"""Delay and throughput of the streaming pipeline per replay rate (owner: Member 4).

For every rate (events/s) in --rates, plus one "fast" run (replayer as fast as it can), repeated
--repeats times:
  1. fresh start: cancel the Flink job, restart the TaskManager (avoids the Metaspace error after
     many resubmits, docs/stream-questions.md S9), delete the rec:session:* snapshots, submit the
     job with KAFKA_START=latest
  2. replay the same first --events rows of --input with Member 1's replayer
  3. watch the Kafka consumer lag (Flink metric pendingRecords) every second until it is 0 and
     every event has been processed
  4. record
       delay:      avg, p50, p95, p99, max of written_at - last_sent_at (scripts/measure_delay.py, Member 3)
       send rate:  the replayer's SUMMARY avg_rate
       throughput: events / (first send -> newest written_at), and Flink's peak records-in per second
       lag:        largest lag, and the lag when the replayer finished
       catch-up:   newest written_at - newest sent_at = how long the job still worked after the last send
       behind:     True when catch-up > --behind-s (2 s): a backlog built up during the replay,
                   so the job did not keep up with this rate
The median of the repeats goes into evaluation/results/delay_throughput.csv (every single run into
delay_throughput_runs.csv), and two charts are drawn.

Usage (from the project folder; full stack running: docker compose up -d; pip install redis matplotlib):
  python scripts/run_delay_throughput_test.py
  python scripts/run_delay_throughput_test.py --rates 100 500 --repeats 1 --events 5000   # quick check
"""
import argparse
import csv
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.request

import redis

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RESULTS = os.path.join(ROOT, "evaluation", "results")
FLINK = os.getenv("FLINK_URL_LAPTOP", "http://127.0.0.1:8081")
ENV = dict(os.environ, MSYS_NO_PATHCONV="1")      # Git Bash on Windows: keep /opt/... paths as they are


def sh(cmd, timeout=600):
    """Run a command, return its output (stdout + stderr); raise if it fails."""
    out = subprocess.run(cmd, cwd=ROOT, env=ENV, capture_output=True, text=True, timeout=timeout)
    if out.returncode != 0:
        raise RuntimeError("%s failed:\n%s%s" % (" ".join(cmd), out.stdout[-2000:], out.stderr[-2000:]))
    return out.stdout + out.stderr


def flink(path, method="GET"):
    req = urllib.request.Request(FLINK + path, method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        body = resp.read()
    return json.loads(body) if body else None


def snapshot_times(r, since_ms):
    """(newest last_sent_at, newest written_at) of the snapshots written since since_ms."""
    sent, written = 0, 0
    keys = list(r.scan_iter("rec:session:*", count=1000))
    for i in range(0, len(keys), 1000):
        for raw in r.mget(keys[i:i + 1000]):
            if raw:
                snap = json.loads(raw)
                if snap["written_at"] >= since_ms:
                    sent, written = max(sent, snap["last_sent_at"]), max(written, snap["written_at"])
    return sent, written


def metric_sum(job, vertex, suffix, exact=False):
    """Sum over the subtasks of the metric named `suffix` (exact) or ending with it."""
    base = "/jobs/%s/vertices/%s/subtasks/metrics" % (job, vertex)
    names = [m["id"] for m in flink(base) if (m["id"] == suffix if exact else m["id"].endswith(suffix))]
    if not names:
        return None
    values = flink(base + "?get=" + urllib.request.quote(names[0]) + "&agg=sum")
    return int(float(values[0]["sum"])) if values else None


def wait_until(check, timeout, step=1.0, what="condition"):
    end = time.time() + timeout
    while time.time() < end:
        try:
            value = check()
            if value:
                return value
        except Exception:            # noqa: BLE001  (service still starting)
            pass
        time.sleep(step)
    raise TimeoutError("timed out waiting for " + what)


def fresh_job(r, parallelism):
    for job in flink("/jobs/overview")["jobs"]:
        if job["state"] == "RUNNING":
            flink("/jobs/%s?mode=cancel" % job["jid"], method="PATCH")
    sh(["docker", "compose", "restart", "flink-taskmanager"])
    wait_until(lambda: sum(tm["freeSlots"] for tm in flink("/taskmanagers")["taskmanagers"]) >= parallelism,
               120, what="TaskManager slots")
    keys = [k for k in r.scan_iter("rec:session:*", count=1000)]
    for i in range(0, len(keys), 1000):
        r.delete(*keys[i:i + 1000])
    out = sh(["docker", "compose", "exec", "-T", "-e", "KAFKA_START=latest", "-e", "PARALLELISM=%d" % parallelism,
              "flink-jobmanager", "flink", "run", "-d", "-py", "/opt/flink/jobs/stream_job.py"])
    job = re.search(r"JobID ([0-9a-f]{32})", out).group(1)

    def all_running():
        detail = flink("/jobs/" + job)
        return detail if detail["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in detail["vertices"]) else None
    detail = wait_until(all_running, 120, what="job RUNNING")
    time.sleep(10)                    # let the Kafka reader take its partitions (offset = latest) first
    return job, detail["vertices"][0]["id"], detail["vertices"][-1]["id"]


def one_run(r, args, rate):
    job, source, last = fresh_job(r, args.parallelism)
    lag_samples = []                  # (seconds since start, Kafka lag)
    in_rates = []                     # Flink records-in per second of the scoring task (summed over subtasks)
    stop = threading.Event()
    start = time.time()

    def watch():
        while not stop.is_set():
            try:
                lag_samples.append((time.time() - start, metric_sum(job, source, ".pendingRecords") or 0))
                in_rates.append(metric_sum(job, last, "numRecordsInPerSecond", exact=True) or 0)
            except Exception:          # noqa: BLE001
                pass
            stop.wait(1.0)
    watcher = threading.Thread(target=watch, daemon=True)
    watcher.start()

    mode = ["--mode", "fast"] if rate == "fast" else ["--mode", "rate", "--rate", str(rate)]
    since_ms = int(start * 1000)
    out = sh(["docker", "compose", "run", "--rm", "replayer", "--input", args.input, "--max-events",
              str(args.events)] + mode, timeout=7200)
    replay_end = time.time() - start
    summary = re.search(r"SUMMARY .*sent=(\d+).*elapsed=([\d.]+)s avg_rate=([\d,]+)/s", out)   # e.g. avg_rate=1,999/s
    sent, elapsed_s, send_rate = int(summary.group(1)), float(summary.group(2)), int(summary.group(3).replace(",", ""))

    def caught_up():
        done = flink("/jobs/" + job)["vertices"][-1]["metrics"]["read-records"]
        lag = metric_sum(job, source, ".pendingRecords")
        return lag == 0 and done >= sent
    wait_until(caught_up, 1800, step=0.5, what="lag 0")
    time.sleep(1)
    stop.set()
    watcher.join()

    delay = json.loads(subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "measure_delay.py"),
                                       "--since", str(since_ms), "--json"],
                                      capture_output=True, text=True).stdout)
    # times from the snapshots themselves (sent_at: replayer, written_at: Flink; same Docker host clock)
    send_end_ms, processed_end_ms = snapshot_times(r, since_ms)
    send_start_ms = send_end_ms - elapsed_s * 1000
    catch_up_s = max(0.0, (processed_end_ms - send_end_ms) / 1000)
    lag_at_end = min(lag_samples, key=lambda s: abs(s[0] - replay_end))[1] if lag_samples else 0
    return {
        "rate": rate, "events": sent, "send_rate": send_rate,
        "throughput_eps": round(sent / ((processed_end_ms - send_start_ms) / 1000), 1),
        "flink_in_rate_max": max([v for v in in_rates] or [0]),
        "catch_up_s": round(catch_up_s, 2),
        "max_lag": max([lag for _, lag in lag_samples] or [0]),
        "lag_at_replay_end": lag_at_end,
        "behind": catch_up_s > args.behind_s,
        "snapshots": delay.get("snapshots", 0),
        "delay_avg_ms": delay.get("avg_ms"), "delay_p50_ms": delay.get("p50_ms"),
        "delay_p95_ms": delay.get("p95_ms"), "delay_p99_ms": delay.get("p99_ms"),
        "delay_max_ms": delay.get("max_ms"),
    }


NUMERIC = ["events", "send_rate", "throughput_eps", "flink_in_rate_max", "catch_up_s", "max_lag",
           "lag_at_replay_end", "snapshots",
           "delay_avg_ms", "delay_p50_ms", "delay_p95_ms", "delay_p99_ms", "delay_max_ms"]


def median_row(rate, runs):
    row = {"rate": rate, "repeats": len(runs)}
    for col in NUMERIC:
        values = [run[col] for run in runs if run[col] is not None]
        row[col] = statistics.median(values) if values else None
    row["behind_runs"] = sum(run["behind"] for run in runs)
    return row


def write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def charts(rows):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    labels = [str(r["rate"]) for r in rows]
    fig, ax = plt.subplots(figsize=(7, 4))
    for col, name in (("delay_p50_ms", "p50"), ("delay_p95_ms", "p95"), ("delay_p99_ms", "p99")):
        ax.plot(labels, [r[col] for r in rows], marker="o", label=name)
    ax.set_yscale("log")
    ax.set_xlabel("replay rate (events/s; fast = as fast as possible)")
    ax.set_ylabel("delay written_at - last_sent_at (ms, log)")
    ax.set_title("Delay vs replay rate (median of runs)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(RESULTS, "delay_vs_rate.png"), dpi=110)

    fig, ax = plt.subplots(figsize=(7, 4))
    ax.plot(labels, [r["send_rate"] for r in rows], marker="o", label="achieved send rate")
    ax.plot(labels, [r["throughput_eps"] for r in rows], marker="o", label="processed (first send -> last snapshot)")
    ax.set_xlabel("replay rate (events/s)")
    ax.set_yscale("log")
    ax.set_ylabel("events/s (log)")
    ax.set_title("Throughput vs replay rate (median of runs)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(RESULTS, "throughput_vs_rate.png"), dpi=110)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rates", nargs="+", type=int, default=[100, 500, 1000, 2000])
    ap.add_argument("--no-fast", action="store_true", help="skip the 'fast' run")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--events", type=int, default=30000, help="events per run (the first N rows of --input)")
    ap.add_argument("--input", default="/data/sample/sample_nov_replay.csv", help="path inside the replayer container")
    ap.add_argument("--parallelism", type=int, default=2, help="Flink job parallelism (job default 2)")
    ap.add_argument("--charts-only", action="store_true", help="only redraw the charts from delay_throughput.csv")
    ap.add_argument("--behind-s", type=float, default=2.0,
                    help="a run is 'behind' when the job needs more than this many seconds after the last send")
    args = ap.parse_args()

    if args.charts_only:
        with open(os.path.join(RESULTS, "delay_throughput.csv"), encoding="utf-8") as f:
            charts([{k: (float(v) if k != "rate" and v not in ("", "None") else v) for k, v in row.items()}
                    for row in csv.DictReader(f)])
        return 0
    r = redis.Redis(host=os.getenv("REDIS_HOST", "127.0.0.1"), port=int(os.getenv("REDIS_PORT", "6379")),
                    decode_responses=True)
    subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "seed_fake_snapshots.py"), "--clear"], check=True)
    rates = list(args.rates) + ([] if args.no_fast else ["fast"])
    all_runs, rows = [], []
    for rate in rates:
        runs = []
        for i in range(args.repeats):
            run = one_run(r, args, rate)
            run["repeat"] = i + 1
            runs.append(run)
            print("rate %-5s run %d: sent %d at %d/s, processed %.0f/s, catch-up %.1fs, lag max %d / at end %d, "
                  "behind %s | delay p50 %s p95 %s p99 %s max %s ms (%d snapshots)"
                  % (rate, i + 1, run["events"], run["send_rate"], run["throughput_eps"], run["catch_up_s"],
                     run["max_lag"], run["lag_at_replay_end"], run["behind"], run["delay_p50_ms"],
                     run["delay_p95_ms"], run["delay_p99_ms"], run["delay_max_ms"], run["snapshots"]), flush=True)
        all_runs += runs
        rows.append(median_row(rate, runs))
    os.makedirs(RESULTS, exist_ok=True)
    write_csv(os.path.join(RESULTS, "delay_throughput_runs.csv"), all_runs)
    write_csv(os.path.join(RESULTS, "delay_throughput.csv"), rows)
    charts(rows)
    print("\nmedian of %d runs per rate:" % args.repeats)
    for row in rows:
        print(row)
    return 0


if __name__ == "__main__":
    sys.exit(main())
