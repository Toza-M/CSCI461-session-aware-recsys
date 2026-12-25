"""Make a user-based (default) or session-based sample of a REES46 CSV (.csv or .csv.gz). Standard library only.

Usage:
  python scripts/make_sample.py --input data/raw/2019-Oct.csv --output data/sample/sample_oct.csv
  python scripts/make_sample.py --input data/raw/2019-Nov.csv --output data/sample/sample_nov_replay.csv \
      --start 2019-11-24 --end 2019-12-01
  python scripts/make_sample.py --input data/raw/2019-Oct.csv --output data/sample/tiny.csv --max-rows 2000
  python scripts/make_sample.py --by session ...       # the old session-based sampling

How it works:
  * --by user (default): whole USERS are sampled. A user is kept when md5("<seed>:<user_id>")
    falls under --fraction, and then EVERY event of that user is kept. A session belongs to one
    user, so whole sessions are kept too, and the same users are kept in every file (October and
    November) when the same seed and fraction are used: the model sees the history of the users
    that the replay later sends.
  * --by session: whole sessions are kept when md5("<seed>:<user_session>") falls under
    --fraction (the earlier behaviour; a user's other sessions are kept or dropped independently).
  * The same seed and fraction always give the same sample on any machine.
  * The input is streamed line by line (low memory). Lines are copied unchanged, keeping the
    header, column order and empty values. The output keeps the input order, so it stays
    sorted by event_time (REES46 files are sorted; if an unsorted input is detected, the
    output is sorted and a warning is printed).
  * --start is inclusive and --end is exclusive ("2019-11-24" or "2019-11-24 12:00:00").
    A session that crosses the window edge keeps only its events inside the window.
  * --max-rows N replaces --fraction: a first counting pass sets fraction = N / rows, so the
    sample covers the whole period with about N rows (approximate: sessions vary in length).
  * Rows with an empty user_session are skipped (they belong to no session).
"""
import argparse
import csv
import gzip
import hashlib
import os
import re
import sys
import time

EXPECTED_HEADER = ["event_time", "event_type", "product_id", "category_id", "category_code",
                   "brand", "price", "user_id", "user_session"]
TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}( \d{2}:\d{2}:\d{2})?$")
HASH_SPACE = float(1 << 64)


def open_text(path: str, mode: str):
    if path.endswith(".gz"):
        return gzip.open(path, mode + "t", encoding="utf-8", newline="")
    return open(path, mode, encoding="utf-8", newline="")


def session_score(key: str, seed: int) -> float:
    """Stable value in [0, 1) per key (a user_id or a user_session): the same on every machine and run."""
    digest = hashlib.md5(f"{seed}:{key}".encode()).digest()
    return int.from_bytes(digest[:8], "big") / HASH_SPACE


def split_fields(line: str):
    """Return (event_time, user_id, user_session) from a raw CSV line."""
    if '"' in line:                                    # rare: quoted field, use the real parser
        row = next(csv.reader([line]))
        return row[0], row[-2], row[-1]
    user, session = line.rstrip("\r\n").rsplit(",", 2)[-2:]
    return line[:line.index(",")], user, session


def in_window(ts: str, start, end) -> bool:
    # event_time is fixed-width "YYYY-MM-DD HH:MM:SS UTC", so string order equals time order
    return (start is None or ts >= start) and (end is None or ts < end)


def count_rows(path: str, start, end) -> int:
    n = 0
    with open_text(path, "r") as f:
        next(f)
        for line in f:
            ts = line[:19]
            if end is not None and ts >= end:
                break
            if in_window(ts, start, end):
                n += 1
    return n


def main() -> int:
    ap = argparse.ArgumentParser(description="User-based (default) or session-based sample of a REES46 CSV.",
                                 epilog="See the docstring at the top of this file for details.")
    ap.add_argument("--input", required=True, help=".csv or .csv.gz")
    ap.add_argument("--output", required=True, help=".csv or .csv.gz")
    group = ap.add_mutually_exclusive_group()
    group.add_argument("--fraction", type=float, default=None, help="share of users/sessions to keep (default 0.01)")
    group.add_argument("--max-rows", type=int, default=None, help="target row count (approximate)")
    ap.add_argument("--seed", type=int, default=461, help="hash seed (default 461)")
    ap.add_argument("--by", choices=["user", "session"], default="user",
                    help="sample whole users (default) or whole sessions")
    ap.add_argument("--start", help="inclusive, e.g. 2019-11-24")
    ap.add_argument("--end", help="exclusive, e.g. 2019-12-01")
    args = ap.parse_args()

    for name in ("start", "end"):
        value = getattr(args, name)
        if value is not None and not TIME_RE.match(value):
            ap.error(f"--{name} must look like 2019-11-24 or '2019-11-24 12:00:00'")

    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    t0 = time.time()
    if args.max_rows is not None:
        total = count_rows(args.input, args.start, args.end)
        fraction = min(1.0, args.max_rows / total) if total else 1.0
        print(f"counting pass: {total:,} rows in range -> fraction {fraction:.8f}", file=sys.stderr)
    else:
        fraction = 0.01 if args.fraction is None else args.fraction
    if not 0 < fraction <= 1:
        ap.error("--fraction must be in (0, 1]")

    read = in_range = written = empty_session = out_of_order = 0
    kept_sessions, kept_users = set(), set()
    unsorted_rows = []                                  # only used if the input is not sorted
    prev_ts = ""

    with open_text(args.input, "r") as src, open_text(args.output, "w") as dst:
        header = src.readline()
        if next(csv.reader([header])) != EXPECTED_HEADER:
            sys.exit(f"Unexpected header in {args.input}:\n  {header.strip()}\n"
                     f"expected:\n  {','.join(EXPECTED_HEADER)}")
        dst.write(header.rstrip("\r\n") + "\n")

        for line in src:
            read += 1
            if read % 5_000_000 == 0:
                print(f"  {read:,} rows read, {written:,} written ({time.time() - t0:.0f}s)",
                      file=sys.stderr)
            ts, user, session = split_fields(line)
            ts = ts[:19]
            if ts < prev_ts:
                out_of_order += 1
            else:
                prev_ts = ts
            if args.end is not None and ts >= args.end and not out_of_order:
                break                                   # sorted input: nothing later is in range
            if not in_window(ts, args.start, args.end):
                continue
            in_range += 1
            if not session:
                empty_session += 1
                continue
            if session_score(user if args.by == "user" else session, args.seed) < fraction:
                kept_sessions.add(session)
                kept_users.add(user)
                out = line.rstrip("\r\n") + "\n"
                if out_of_order:
                    unsorted_rows.append(out)
                else:
                    dst.write(out)
                written += 1

    if out_of_order:
        # rare path: re-read what we wrote, merge with the rest and sort the whole sample by time
        print(f"WARNING: input is not sorted by event_time ({out_of_order:,} rows out of order); "
              f"sorting the output", file=sys.stderr)
        with open_text(args.output, "r") as f:
            head = f.readline()
            rows = f.readlines() + unsorted_rows
        rows.sort(key=lambda r: r[:19])
        with open_text(args.output, "w") as f:
            f.write(head)
            f.writelines(rows)

    print(f"input            {args.input}\n"
          f"output           {args.output}\n"
          f"sampled by       {args.by}\n"
          f"seed / fraction  {args.seed} / {fraction:.8f}\n"
          f"window           [{args.start or 'begin'}, {args.end or 'end'})\n"
          f"rows read        {read:,}\n"
          f"rows in window   {in_range:,}\n"
          f"empty session    {empty_session:,} (skipped)\n"
          f"users kept       {len(kept_users):,}\n"
          f"sessions kept    {len(kept_sessions):,}\n"
          f"rows written     {written:,}\n"
          f"input sorted     {'yes' if not out_of_order else 'NO (output was sorted)'}\n"
          f"time             {time.time() - t0:.0f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
