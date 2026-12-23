"""Print the state and counters of the running Flink streaming job (the numbers the Flink UI shows).

Reads the Flink REST API (http://127.0.0.1:8081). Standard library only.

Usage:  python scripts/stream_metrics.py            # the RUNNING job (or the newest one)
        python scripts/stream_metrics.py <job-id>
"""
import json
import sys
from urllib.request import urlopen

BASE = "http://127.0.0.1:8081"
COUNTERS = ("malformed_events", "accepted_events", "duplicate_events", "late_events_dropped",
            "skipped_no_model_version", "sessions_closed", "snapshots_written")


def get(path):
    with urlopen(BASE + path, timeout=10) as resp:
        return json.load(resp)


def main():
    jobs = get("/jobs/overview")["jobs"]
    if len(sys.argv) > 1:
        job = next(j for j in jobs if j["jid"] == sys.argv[1])
    else:
        running = [j for j in jobs if j["state"] == "RUNNING"]
        job = (running or sorted(jobs, key=lambda j: j["start-time"]))[-1]
    detail = get("/jobs/%s" % job["jid"])
    print("job %s  %s  state=%s" % (job["jid"], job["name"], detail["state"]))

    totals = dict.fromkeys(COUNTERS, 0)
    for v in detail["vertices"]:
        m = v["metrics"]
        print("  %-55s %-8s records in=%-7d out=%-7d" % (v["name"][:55], v["status"],
                                                          m["read-records"], m["write-records"]))
        available = [x["id"] for x in get("/jobs/%s/vertices/%s/subtasks/metrics" % (job["jid"], v["id"]))]
        wanted = [x for x in available if x.split(".")[-1] in COUNTERS]
        if wanted:
            values = get("/jobs/%s/vertices/%s/subtasks/metrics?get=%s&agg=sum"
                         % (job["jid"], v["id"], ",".join(wanted)))
            for x in values:
                totals[x["id"].split(".")[-1]] += int(x["sum"])
    checkpoints = get("/jobs/%s/checkpoints" % job["jid"])["counts"]
    print("  counters: " + ", ".join("%s=%d" % (k, totals[k]) for k in COUNTERS))
    print("  checkpoints: completed=%d failed=%d restored=%d"
          % (checkpoints["completed"], checkpoints["failed"], checkpoints["restored"]))


if __name__ == "__main__":
    main()
