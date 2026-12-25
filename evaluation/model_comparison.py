"""Offline model comparison on the TEST period: next-item prediction inside sessions (owner: Member 4).

Question: is the session-aware hybrid (the stream job's logic) better than simpler methods?

Protocol
  1. Test sessions = sessions whose events all fall in the test period (split dates of
     config/model.yml, split.active). Events are cleaned with the silver rules (docs/data-layer.md).
  2. Each session is replayed event by event. After event i (i = 1 .. n-1), every method recommends
     10 items using ONLY the session's events 1..i; the target is the product of event i+1.
     Two targets are reported:
       all  = the next product, whatever it is (re-viewing the same product counts)
       new  = only steps whose next product was NOT seen earlier in the session
  3. HitRate@10, NDCG@10 and coverage come from spark/jobs/batch/metrics.py (Member 2).

Methods (all candidates are read from Redis, as loaded by Member 2's batch jobs)
  popularity    top 10 of `popular`
  als           top 10 of cand:user:{user_id} (empty list = miss when the user has none)
  co_view_last  top 10 of cand:item:{last product of the session}
  hybrid        recsys_logic.recommend() from flink/jobs (Member 3) = exactly the production scoring,
                with the production settings (filter_viewed = true)
  hybrid_no_filter  the same with filter_viewed = false (items viewed in the session may come back)

Leakage guards (asserted; the script stops if one fails)
  - model metadata.json: train_to < test start
  - `popular` scores = popularity recomputed from training-window events only (and NOT equal to the
    same computation including test days)
  - sampled cand:item:* scores = co-view counts recomputed from training-window sessions only
  - every evaluated event lies inside the test period, every session starts inside it

Usage (from the project folder; Redis and HDFS running; pip install redis PyYAML matplotlib):
  python evaluation/model_comparison.py                      # all test sessions of data.sample (model.yml)
  python evaluation/model_comparison.py --max-sessions 500   # quick run
  python evaluation/model_comparison.py --ablation           # investigation: which part of the hybrid helps
"""
import argparse
import csv
import dataclasses
import json
import os
import random
import sys
import time
import urllib.request
from collections import Counter, defaultdict

import redis
import yaml

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "flink", "jobs"))         # Member 3: production scoring
sys.path.insert(0, os.path.join(ROOT, "spark", "jobs", "batch"))  # Member 2: metric functions
import recsys_logic as rl  # noqa: E402
from metrics import score_user, summarize  # noqa: E402

RESULTS = os.path.join(ROOT, "evaluation", "results")
EVENT_TYPES = ("view", "cart", "purchase")


# ------------------------------------------------------------------ data

def read_clean_events(path):
    """REES46 CSV -> list of event dicts, with the silver rules: required fields present, known
    event_type, price present and >= 0, exact duplicate rows removed."""
    seen, events = set(), []
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            key = tuple(row.values())
            if key in seen:
                continue
            seen.add(key)
            try:
                price = float(row["price"])
                ev = {"date": row["event_time"][:10], "time": row["event_time"], "type": row["event_type"],
                      "product_id": int(row["product_id"]), "user_id": int(row["user_id"]),
                      "session": row["user_session"]}
            except (KeyError, ValueError):
                continue
            if ev["type"] in EVENT_TYPES and ev["session"] and price >= 0:
                events.append(ev)
    return events


def popularity(events, weights):
    score = Counter()
    for e in events:
        score[e["product_id"]] += weights[e["type"]]
    return score


def co_view_counts(events, max_items=50):
    """product -> other -> number of sessions that viewed both (gold co_view rules: views only,
    sessions with more than max_items distinct products skipped)."""
    views = defaultdict(set)
    for e in events:
        if e["type"] == "view":
            views[e["session"]].add(e["product_id"])
    counts = defaultdict(Counter)
    for products in views.values():
        if 2 <= len(products) <= max_items:
            for a in products:
                for b in products:
                    if a != b:
                        counts[a][b] += 1
    return counts


def read_metadata(version):
    """metadata.json of the model, through WebHDFS on the published NameNode port."""
    base = "http://127.0.0.1:9870/webhdfs/v1/recsys/models/als/%s/metadata.json" % version
    with urllib.request.urlopen(base + "?op=OPEN&noredirect=true", timeout=10) as resp:
        location = json.load(resp)["Location"].replace("//datanode:", "//127.0.0.1:")
    with urllib.request.urlopen(location, timeout=10) as resp:
        return json.load(resp)


# ------------------------------------------------------------------ leakage guards

def check(name, ok, detail):
    print("  [%s] %s: %s" % ("PASS" if ok else "FAIL", name, detail))
    if not ok:
        raise SystemExit("STOP: leakage guard failed (%s)" % name)


def leakage_guards(r, dates, train_events, all_events, weights, version):
    print("\n== Leakage guards (training window %s .. %s, test %s .. %s)"
          % (dates["train_from"], dates["validation_to"], dates["test_from"], dates["test_to"]))
    meta = read_metadata(version)
    check("ALS model trained before the test period", meta["train_to"] < dates["test_from"],
          "model %s train_to=%s < test_from=%s" % (version, meta["train_to"], dates["test_from"]))

    redis_pop = {int(m): s for m, s in r.zrevrange("popular", 0, -1, withscores=True)}
    train_pop = popularity(train_events, weights)
    with_test = popularity([e for e in all_events if e["date"] <= dates["test_to"]], weights)
    same_train = all(train_pop[p] == s for p, s in redis_pop.items())
    same_test = all(with_test[p] == s for p, s in redis_pop.items())
    check("`popular` built from training days only", same_train and not same_test,
          "%d of %d scores equal the training-only popularity; equal to popularity incl. test days: %s"
          % (sum(train_pop[p] == s for p, s in redis_pop.items()), len(redis_pop), same_test))

    train_co = co_view_counts(train_events)
    rng = random.Random(1)
    sample = rng.sample(sorted(train_co), 50)
    pairs = mismatches = 0
    for p in sample:
        for other, score in r.zrevrange("cand:item:%d" % p, 0, -1, withscores=True):
            pairs += 1
            mismatches += train_co[p][int(other)] != score
    test_only = [p for p in {e["product_id"] for e in all_events if e["date"] >= dates["test_from"]}
                 if p not in train_co]
    leaked = sum(r.exists("cand:item:%d" % p) for p in test_only[:2000])
    check("cand:item:* built from training sessions only", pairs > 0 and mismatches == 0 and leaked == 0,
          "%d pairs of 50 random lists match the training-only co-view counts (%d mismatches); "
          "products co-viewed only in test days with a list: %d of %d checked"
          % (pairs, mismatches, leaked, min(len(test_only), 2000)))
    return meta


# ------------------------------------------------------------------ evaluation

class Candidates:
    """Redis reads with a small cache (the same lists are needed many times)."""

    def __init__(self, r):
        self.r = r
        self.cache = {}
        self.popular = rl.zset_to_dict(r.zrevrange("popular", 0, -1, withscores=True))

    def zset(self, key):
        if key not in self.cache:
            self.cache[key] = rl.zset_to_dict(self.r.zrevrange(key, 0, -1, withscores=True))
        return self.cache[key]


def top(scores, k):
    return [p for p in sorted(scores, key=lambda p: (-scores[p], p))[:k]]


def ablation_settings(s):
    """The same production recommend() with one part switched off (investigation only)."""
    def weights(**change):
        return dict(s.score_weights, **change)
    return {
        "hybrid_no_popularity": dataclasses.replace(s, score_weights=weights(popularity=0.0)),
        "hybrid_no_als": dataclasses.replace(s, score_weights=weights(als=0.0)),
        "hybrid_last_item_only": dataclasses.replace(s, co_view_items=1),
        "hybrid_co_view_only_last_item": dataclasses.replace(
            s, co_view_items=1, score_weights=weights(als=0.0, popularity=0.0)),
    }


def evaluate(sessions, cands, s, k, ablation=False):
    no_filter = dataclasses.replace(s, filter_viewed=False)
    variants = ablation_settings(s) if ablation else {}
    popular_top = top(cands.popular, k)
    per = defaultdict(list)            # (method, target) -> list of score_user results
    for session_id, events in sessions:
        state = rl.new_session({"user_id": events[0]["user_id"], "event_ts": 0})
        seen = set()
        for i, e in enumerate(events[:-1]):
            rl.add_event(state, {"event_id": "%s:%d" % (session_id, i), "product_id": e["product_id"],
                                 "event_type": e["type"], "sent_at": 0, "event_ts": i}, s)
            seen.add(e["product_id"])
            target = events[i + 1]["product_id"]
            als = cands.zset("cand:user:%d" % state.user_id)
            seeds = rl.recent_items(state, s)
            seed_lists = [(w, cands.zset("cand:item:%d" % p)) for p, w in seeds]
            lists = {
                "popularity": popular_top,
                "als": top(als, k),
                "co_view_last": top(cands.zset("cand:item:%d" % e["product_id"]), k),
                "hybrid": [x["product_id"] for x in rl.recommend(state, als, seed_lists, cands.popular, s)],
                "hybrid_no_filter": [x["product_id"] for x in
                                     rl.recommend(state, als, seed_lists, cands.popular, no_filter)],
            }
            for name, variant in variants.items():
                v_seeds = [(w, cands.zset("cand:item:%d" % p)) for p, w in rl.recent_items(state, variant)]
                lists[name] = [x["product_id"] for x in rl.recommend(state, als, v_seeds, cands.popular, variant)]
            for method, recs in lists.items():
                result = score_user(recs, {target}, k)
                per[(method, "all")].append(result)
                if target not in seen:
                    per[(method, "new")].append(result)
                if ablation and als:            # steps of users that HAVE an ALS list
                    per[(method, "all_als_users")].append(result)
    return per


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default=None,
                    help="October sample CSV; default data/sample/<data.sample>_oct.csv from config/model.yml")
    ap.add_argument("--model-config", default=os.path.join(ROOT, "config", "model.yml"))
    ap.add_argument("--max-sessions", type=int, default=0, help="0 = all test sessions")
    ap.add_argument("--ablation", action="store_true",
                    help="investigation: hybrid variants with one part off -> results/hybrid_ablation.csv")
    ap.add_argument("--redis-host", default=os.getenv("REDIS_HOST", "127.0.0.1"))
    ap.add_argument("--redis-port", type=int, default=int(os.getenv("REDIS_PORT", "6379")))
    args = ap.parse_args()
    t0 = time.time()

    with open(args.model_config, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    dates = dict(cfg["split"][cfg["split"]["active"]])
    if args.input is None:                                   # same sample as the data layer (data.sample)
        name = (cfg.get("data") or {}).get("sample")
        args.input = os.path.join(ROOT, "data", "sample", "%s_oct.csv" % name if name else "sample_oct.csv")
    k = cfg["evaluation"]["k"]
    weights = {t: float(cfg["event_weights"][t]) for t in EVENT_TYPES}
    s = rl.load_settings(args.model_config, env={})          # production defaults (filter_viewed = true)
    r = redis.Redis(host=args.redis_host, port=args.redis_port, decode_responses=True)
    version = r.get("model:version")
    print("split '%s', k=%d, model %s, input %s" % (cfg["split"]["active"], k, version, args.input))

    events = read_clean_events(args.input)
    train = [e for e in events if dates["train_from"] <= e["date"] <= dates["validation_to"]]
    meta = leakage_guards(r, dates, train, events, weights, version)

    # test sessions: every event inside the test period (sessions that started earlier are dropped)
    by_session = defaultdict(list)
    for e in events:
        by_session[e["session"]].append(e)
    sessions, dropped = [], 0
    for sid, evs in by_session.items():
        evs.sort(key=lambda e: e["time"])
        in_test = [dates["test_from"] <= e["date"] <= dates["test_to"] for e in evs]
        if all(in_test):
            if len(evs) >= 2:
                sessions.append((sid, evs))
        elif any(in_test):
            dropped += 1
    sessions.sort()
    if args.max_sessions:
        sessions = random.Random(7).sample(sessions, min(args.max_sessions, len(sessions)))
    check("evaluation events inside the test period",
          all(dates["test_from"] <= e["date"] <= dates["test_to"] for _, evs in sessions for e in evs),
          "%d sessions with >= 2 events; %d sessions crossing the test start dropped" % (len(sessions), dropped))

    catalogue = len({e["product_id"] for e in train})
    cands = Candidates(r)
    per = evaluate(sessions, cands, s, k, args.ablation)

    users_with_als = sum(1 for sid, evs in sessions if cands.zset("cand:user:%d" % evs[0]["user_id"]))
    rows = []
    for (method, target), results in per.items():
        m = summarize([x for x in results if x is not None], catalogue)
        rows.append({"method": method, "target": target, "hitrate@10": round(m["hit_rate"], 4),
                     "ndcg@10": round(m["ndcg"], 4), "coverage": round(m["coverage"], 4),
                     "events": m["users"], "sessions": len(sessions)})
    os.makedirs(RESULTS, exist_ok=True)
    out = os.path.join(RESULTS, "hybrid_ablation.csv" if args.ablation else "model_comparison.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    print("\n== Results (k=%d; catalogue = %d training products; sessions with an ALS list: %d of %d)"
          % (k, catalogue, users_with_als, len(sessions)))
    print("%-17s %-4s %10s %9s %9s %8s" % ("method", "tgt", "hitrate@10", "ndcg@10", "coverage", "events"))
    for row in rows:
        print("%-17s %-4s %10.4f %9.4f %9.4f %8d" % (row["method"], row["target"], row["hitrate@10"],
                                                     row["ndcg@10"], row["coverage"], row["events"]))
    if not args.ablation:
        chart(rows)
    print("\nwritten %s (+ chart unless --ablation) (model %s, train_to %s) in %.0f s"
          % (out, version, meta["train_to"], time.time() - t0))


def chart(rows):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    methods = list(dict.fromkeys(r["method"] for r in rows))
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, target in zip(axes, ("all", "new")):
        sub = {r["method"]: r for r in rows if r["target"] == target}
        x = range(len(methods))
        ax.bar([i - 0.2 for i in x], [sub[m]["hitrate@10"] for m in methods], 0.4, label="HitRate@10")
        ax.bar([i + 0.2 for i in x], [sub[m]["ndcg@10"] for m in methods], 0.4, label="NDCG@10")
        ax.set_xticks(list(x))
        ax.set_xticklabels(methods, rotation=20)
        ax.set_title("next item: %s (%d steps)" % (target, sub[methods[0]]["events"]))
    axes[0].legend()
    fig.suptitle("Next-item prediction on the test period")
    fig.tight_layout()
    fig.savefig(os.path.join(RESULTS, "model_comparison.png"), dpi=110)


if __name__ == "__main__":
    main()
