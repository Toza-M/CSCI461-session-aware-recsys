"""Validate a sample made by make_sample.py, optionally against the full file. Standard library only.

Usage:
  python scripts/validate_sample.py --sample data/sample/sample_oct.csv --full data/raw/2019-Oct.csv
  python scripts/validate_sample.py --sample data/sample/sample_nov_replay.csv --full data/raw/2019-Nov.csv \
      --start 2019-11-24 --end 2019-12-01
  python scripts/validate_sample.py --sample data/sample/tiny.csv          (sample-only checks, fast)

Reports row/distinct counts, time range, sort order, empty values per column and file size.
With --full it streams the full file once to compare event_type shares (inside the same
--start/--end window) and to prove that no session was split: for --check-sessions random
sampled sessions, the event count in the sample must equal the count in the full file.
Exits 1 if a hard check fails (header, sort order, split session).
"""
import argparse
import csv
import gzip
import os
import random
import sys
import time
from collections import Counter

EXPECTED_HEADER = ["event_time", "event_type", "product_id", "category_id", "category_code",
                   "brand", "price", "user_id", "user_session"]
EVENT_TYPES = ("view", "cart", "purchase")


def open_text(path: str):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return open(path, encoding="utf-8", newline="")


def fast_fields(line: str):
    """(event_time[:19], event_type, user_session) from a raw line, without the csv module."""
    if '"' in line:
        row = next(csv.reader([line]))
        return row[0][:19], row[1], row[-1]
    parts = line.rstrip("\r\n").split(",")
    return parts[0][:19], parts[1], parts[-1]


def in_window(ts, start, end):
    return (start is None or ts >= start) and (end is None or ts < end)


def shares(counter: Counter, total: int):
    return {t: (100.0 * counter[t] / total if total else 0.0) for t in EVENT_TYPES}


def main() -> int:
    ap = argparse.ArgumentParser(description="Validate a REES46 sample.")
    ap.add_argument("--sample", required=True)
    ap.add_argument("--full", help="full file to compare against (.csv or .csv.gz)")
    ap.add_argument("--start", help="same --start used for the sample (inclusive)")
    ap.add_argument("--end", help="same --end used for the sample (exclusive)")
    ap.add_argument("--check-sessions", type=int, default=1000, help="sessions to verify (default 1000)")
    ap.add_argument("--seed", type=int, default=461, help="seed for choosing sessions to verify")
    args = ap.parse_args()

    failures = []
    t0 = time.time()

    # ---------------------------------------------------------------- sample-only checks
    rows = 0
    sessions, users, products = Counter(), set(), set()
    types = Counter()
    empties = Counter()
    min_ts, max_ts, prev_ts, unsorted = None, None, "", 0
    with open_text(args.sample) as f:
        reader = csv.reader(f)
        header = next(reader)
        for row in reader:
            rows += 1
            ts = row[0][:19]
            if ts < prev_ts:
                unsorted += 1
            prev_ts = max(prev_ts, ts)
            min_ts = ts if min_ts is None or ts < min_ts else min_ts
            max_ts = ts if max_ts is None or ts > max_ts else max_ts
            types[row[1]] += 1
            products.add(row[2])
            users.add(row[7])
            sessions[row[8]] += 1
            for name, value in zip(EXPECTED_HEADER, row):
                if value == "":
                    empties[name] += 1

    size = os.path.getsize(args.sample)
    print(f"== Sample: {args.sample}")
    print(f"file size            {size:,} bytes ({size / 1e6:.2f} MB)")
    print(f"rows                 {rows:,}")
    print(f"distinct user_session {len(sessions):,}  (avg {rows / max(len(sessions), 1):.2f} events/session)")
    print(f"distinct user_id     {len(users):,}")
    print(f"distinct product_id  {len(products):,}")
    print(f"event_time           {min_ts}  ->  {max_ts}")
    hdr_ok = header == EXPECTED_HEADER
    print(f"header / col order   {'OK' if hdr_ok else 'WRONG: ' + ','.join(header)}")
    print(f"sorted by event_time {'yes' if not unsorted else f'NO ({unsorted} rows out of order)'}")
    if not hdr_ok:
        failures.append("header")
    if unsorted:
        failures.append("sort order")
    if rows == 0:
        failures.append("empty sample")
    print("empty values per column:")
    for name in EXPECTED_HEADER:
        n = empties[name]
        print(f"  {name:<14} {n:>10,}  ({100.0 * n / max(rows, 1):5.2f}%)")

    sample_shares = shares(types, rows)
    if not args.full:
        print("event_type share:    " + "  ".join(f"{t} {sample_shares[t]:.3f}%" for t in EVENT_TYPES))
        print("(no --full given: skipped share comparison and split-session check)")
        return finish(failures, t0)

    # ---------------------------------------------------------------- one pass over the full file
    check = random.Random(args.seed).sample(sorted(sessions), min(args.check_sessions, len(sessions)))
    full_in_window = Counter({s: 0 for s in check})     # events inside the window
    full_outside = Counter()                            # events of checked sessions outside it
    full_types, full_rows = Counter(), 0
    with open_text(args.full) as f:
        next(f)
        for i, line in enumerate(f, 1):
            if i % 10_000_000 == 0:
                print(f"  ... {i:,} full-file rows ({time.time() - t0:.0f}s)", file=sys.stderr)
            ts, etype, session = fast_fields(line)
            inside = in_window(ts, args.start, args.end)
            if inside:
                full_rows += 1
                full_types[etype] += 1
            if session in full_in_window:
                if inside:
                    full_in_window[session] += 1
                else:
                    full_outside[session] += 1

    full_shares = shares(full_types, full_rows)
    window = f"[{args.start or 'begin'}, {args.end or 'end'})"
    print(f"== Compared with full file: {args.full}  window {window}")
    print(f"full-file rows in window {full_rows:,}  -> sample is {100.0 * rows / max(full_rows, 1):.3f}% of rows")
    print(f"{'event_type':<10} {'sample':>9} {'full':>9} {'diff (pp)':>10}")
    for t in EVENT_TYPES:
        print(f"{t:<10} {sample_shares[t]:>8.3f}% {full_shares[t]:>8.3f}% {sample_shares[t] - full_shares[t]:>+10.3f}")
    other = set(types) - set(EVENT_TYPES)
    if other:
        print(f"unexpected event_type values in sample: {sorted(other)}")

    split = [s for s in check if sessions[s] != full_in_window[s]]
    crossing = sum(1 for s in check if full_outside[s])
    print(f"split-session check  {len(check) - len(split)}/{len(check)} random sampled sessions have the same "
          f"event count as in the full file{' (inside the window)' if args.start or args.end else ''}")
    if args.start or args.end:
        print(f"                     {crossing}/{len(check)} of them also have events outside the window "
              f"(cut by the time window, expected near its edges)")
    for s in split[:5]:
        print(f"  MISMATCH {s}: sample {sessions[s]} vs full {full_in_window[s]}")
    if split:
        failures.append("split sessions")
    return finish(failures, t0)


def finish(failures, t0) -> int:
    print(f"== {'PASS' if not failures else 'FAIL: ' + ', '.join(failures)}  ({time.time() - t0:.0f}s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
