"""Replay REES46 CSV events into Kafka as if customers were shopping live.

Usage:
  python replay.py --input data/sample/tiny.csv --mode rate --rate 100 --bootstrap 127.0.0.1:9094
  docker compose run --rm replayer --input /data/sample/tiny.csv --mode rate --rate 100

See replayer/README.md for all options and examples. Message contract: docs/kafka-guide.md.
"""
import argparse
import calendar
import csv
import functools
import gzip
import json
import os
import re
import signal
import sys
import time

COLUMNS = ["event_time", "event_type", "product_id", "category_id", "category_code",
           "brand", "price", "user_id", "user_session"]
EVENT_TYPES = {"view", "cart", "purchase"}   # = contracts/event.schema.json; other values are skipped as malformed
TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}( \d{2}:\d{2}:\d{2})?$")
PROGRESS_EVERY = 10_000
MAX_WARNINGS = 20


class MalformedRow(ValueError):
    """A CSV row that cannot be turned into a valid event."""


# --------------------------------------------------------------------------- pure functions
def source_name(path: str) -> str:
    """File name without directories and .csv/.csv.gz, used as the event_id prefix."""
    name = os.path.basename(path)
    for ext in (".csv.gz", ".csv"):
        if name.endswith(ext):
            return name[: -len(ext)]
    return name


@functools.lru_cache(maxsize=4096)
def parse_event_ts(event_time: str) -> int:
    """'2019-10-01 00:00:05 UTC' -> epoch milliseconds (UTC)."""
    if len(event_time) < 19 or (len(event_time) > 19 and event_time[19:].strip() not in ("UTC", "")):
        raise MalformedRow(f"bad event_time {event_time!r}")
    try:
        return calendar.timegm(time.strptime(event_time[:19], "%Y-%m-%d %H:%M:%S")) * 1000
    except ValueError:
        raise MalformedRow(f"bad event_time {event_time!r}") from None


def row_to_event(row: list, source: str, row_number: int) -> dict:
    """Convert one CSV row (list of 9 strings) to the message value, without sent_at.

    Raises MalformedRow if the row cannot be converted.
    """
    if len(row) != len(COLUMNS):
        raise MalformedRow(f"expected {len(COLUMNS)} columns, got {len(row)}")
    event_time, event_type, product_id, category_id, category_code, brand, price, user_id, session = row
    if event_type not in EVENT_TYPES:
        raise MalformedRow(f"unknown event_type {event_type!r}")
    if not session:
        raise MalformedRow("empty user_session (no message key)")
    try:
        return {
            "event_id": f"{source}:{row_number}",
            "event_time": event_time,
            "event_ts": parse_event_ts(event_time),
            "event_type": event_type,
            "product_id": int(product_id),
            "category_id": int(category_id),
            "category_code": category_code or None,
            "brand": brand or None,
            "price": float(price),
            "user_id": int(user_id),
            "user_session": session,
        }
    except ValueError as exc:            # int()/float() failures
        if isinstance(exc, MalformedRow):
            raise
        raise MalformedRow(str(exc)) from None


def encode_event(event: dict, sent_at_ms: int) -> bytes:
    """Add sent_at and serialise to compact UTF-8 JSON."""
    event["sent_at"] = sent_at_ms
    return json.dumps(event, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def rate_offset(index: int, rate: float) -> float:
    """Seconds after start at which event number `index` (0-based) is due in rate mode."""
    return index / rate


def realtime_offset(first_ts_ms: int, event_ts_ms: int, speedup: float) -> float:
    """Seconds after start at which an event is due in realtime mode.

    The gap in event time is divided by speedup (60 = one minute of data per second).
    Events that are earlier than the first one (unsorted input) are due immediately.
    """
    return max(0.0, (event_ts_ms - first_ts_ms) / 1000.0 / speedup)


def in_window(event_time: str, start, end) -> bool:
    """--start inclusive, --end exclusive. event_time is fixed-width, so string order = time order."""
    ts = event_time[:19]
    return (start is None or ts >= start) and (end is None or ts < end)


# --------------------------------------------------------------------------- replayer
def open_text(path: str):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return open(path, encoding="utf-8", newline="")


class Replayer:
    def __init__(self, args, producer=None):
        self.args = args
        self.producer = producer
        self.source = source_name(args.input)
        self.stop_reason = None
        self.produced = self.delivered = self.failed = 0
        self.malformed = self.out_of_window = 0
        self.first_failed_row = None
        self.last_row = args.skip_rows
        self.warnings = 0
        self.t0 = None

    # -- logging
    def log(self, msg: str, level: str = "INFO"):
        stamp = time.strftime("%H:%M:%S")
        print(f"{stamp} {level:<5} [run={self.args.run_id}] {msg}", flush=True)

    def warn_row(self, row_number: int, reason: str):
        self.malformed += 1
        self.warnings += 1
        if self.warnings <= MAX_WARNINGS:
            self.log(f"skipping malformed row {row_number}: {reason}", "WARN")
        elif self.warnings == MAX_WARNINGS + 1:
            self.log("more malformed rows: further warnings suppressed (see final count)", "WARN")

    # -- kafka
    def on_delivery(self, row_number, err, msg):
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            if self.first_failed_row is None or row_number < self.first_failed_row:
                self.first_failed_row = row_number
            if self.failed <= MAX_WARNINGS:
                self.log(f"delivery failed for row {row_number}: {err}", "ERROR")

    def send(self, key: bytes, value: bytes, row_number: int):
        callback = functools.partial(self.on_delivery, row_number)
        while True:
            try:
                self.producer.produce(self.args.topic, key=key, value=value, on_delivery=callback)
                break
            except BufferError:             # local queue full: let librdkafka drain it
                self.producer.poll(0.1)
        self.producer.poll(0)

    # -- pacing
    def wait_until(self, due: float):
        """Sleep until t0 + due, staying responsive to Ctrl+C and delivery callbacks."""
        while self.stop_reason is None:
            remaining = self.t0 + due - time.monotonic()
            if remaining <= 0:
                return
            self.producer.poll(min(remaining, 0.1))

    def request_stop(self, signum, _frame):
        self.stop_reason = signal.Signals(signum).name

    # -- main loop
    def run(self) -> int:
        a = self.args
        self.log(f"input={a.input} topic={a.topic} bootstrap={a.bootstrap} mode={a.mode}"
                 + (f" rate={a.rate}/s" if a.mode == "rate" else "")
                 + (f" speedup={a.speedup}x" if a.mode == "realtime" else "")
                 + (f" window=[{a.start or 'begin'}, {a.end or 'end'})" if a.start or a.end else "")
                 + (f" skip_rows={a.skip_rows}" if a.skip_rows else "")
                 + (f" max_events={a.max_events}" if a.max_events else ""))
        first_ts = None
        self.t0 = time.monotonic()
        last_progress = (self.t0, 0)

        with open_text(a.input) as f:
            header = f.readline()
            if next(csv.reader([header]), []) != COLUMNS:
                self.log(f"unexpected header: {header.strip()!r}", "ERROR")
                return 2
            row_number = 0
            for line in f:
                row_number += 1
                if row_number <= a.skip_rows:
                    continue
                if self.stop_reason:
                    break
                # window check on the raw line first (event_time is the fixed-width first field),
                # so skipping millions of rows before --start does not pay for CSV parsing
                if (a.start or a.end) and not line.startswith('"'):
                    if a.end and line[:19] >= a.end and a.sorted_input:
                        self.stop_reason = "end of window"
                        break
                    if not in_window(line, a.start, a.end):
                        self.out_of_window += 1
                        self.last_row = row_number
                        continue
                try:
                    row = next(csv.reader([line]))
                except (csv.Error, StopIteration) as exc:
                    self.warn_row(row_number, f"csv error: {exc}")
                    self.last_row = row_number
                    continue

                if row and (a.start or a.end) and line.startswith('"'):    # rare quoted first field
                    if not in_window(row[0], a.start, a.end):
                        self.out_of_window += 1
                        self.last_row = row_number
                        continue

                try:
                    event = row_to_event(row, self.source, row_number)
                except MalformedRow as exc:
                    self.warn_row(row_number, str(exc))
                    self.last_row = row_number
                    continue

                if a.mode == "rate":
                    self.wait_until(rate_offset(self.produced, a.rate))
                elif a.mode == "realtime":
                    if first_ts is None:
                        first_ts = event["event_ts"]
                    self.wait_until(realtime_offset(first_ts, event["event_ts"], a.speedup))
                if self.stop_reason:          # Ctrl+C arrived while waiting: row not sent
                    break

                value = encode_event(event, int(time.time() * 1000))   # sent_at right before send
                self.send(event["user_session"].encode("utf-8"), value, row_number)
                self.produced += 1
                self.last_row = row_number

                if self.produced % PROGRESS_EVERY == 0:
                    now = time.monotonic()
                    window_rate = (self.produced - last_progress[1]) / max(now - last_progress[0], 1e-9)
                    last_progress = (now, self.produced)
                    self.log(f"progress: {self.produced:,} sent, {self.delivered:,} delivered, "
                             f"{self.failed} failed, {window_rate:,.0f} ev/s, row {row_number:,}, "
                             f"event_time {event['event_time']}")
                if a.max_events and self.produced >= a.max_events:
                    self.stop_reason = "max-events reached"
                    break
            else:
                self.stop_reason = self.stop_reason or "end of input"

        return self.finish()

    def finish(self) -> int:
        self.log(f"stopping ({self.stop_reason}), flushing {len(self.producer)} queued messages ...")
        remaining = self.producer.flush(30)
        elapsed = time.monotonic() - self.t0
        rate = self.produced / elapsed if elapsed > 0 else 0.0
        ok = self.failed == 0 and remaining == 0
        resume = (self.first_failed_row - 1) if self.first_failed_row else self.last_row
        self.log(
            f"SUMMARY run={self.args.run_id} reason='{self.stop_reason}' sent={self.produced} "
            f"delivered={self.delivered} failed={self.failed} unflushed={remaining} "
            f"malformed={self.malformed} out_of_window={self.out_of_window} "
            f"elapsed={elapsed:.1f}s avg_rate={rate:,.0f}/s last_row={self.last_row} "
            f"resume_with='--skip-rows {resume}'",
            "INFO" if ok else "ERROR")
        return 0 if ok else 1


# --------------------------------------------------------------------------- CLI
def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Replay REES46 CSV events into Kafka.")
    ap.add_argument("--input", required=True, help=".csv or .csv.gz with the REES46 header")
    ap.add_argument("--topic", default="shop-events")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                    help="default kafka:9092 (inside Docker); use 127.0.0.1:9094 from your laptop")
    ap.add_argument("--mode", choices=["rate", "fast", "realtime"], default="rate")
    ap.add_argument("--rate", type=float, default=100.0, help="events per second in rate mode (default 100)")
    ap.add_argument("--speedup", type=float, default=60.0,
                    help="realtime mode: data seconds per wall second (default 60)")
    ap.add_argument("--start", help="first event_time to send, inclusive (e.g. 2019-11-24)")
    ap.add_argument("--end", help="event_time to stop at, exclusive (e.g. 2019-12-01)")
    ap.add_argument("--max-events", type=int, default=0, help="stop after N sent events (0 = no limit)")
    ap.add_argument("--skip-rows", type=int, default=0,
                    help="skip the first N data rows (resume: use last_row from the summary)")
    ap.add_argument("--run-id", default=time.strftime("%Y%m%d-%H%M%S"), help="label for the logs")
    ap.add_argument("--unsorted-input", dest="sorted_input", action="store_false",
                    help="do not stop early at --end (only needed if the input is not time-sorted)")
    args = ap.parse_args(argv)
    for name in ("start", "end"):
        value = getattr(args, name)
        if value is not None and not TIME_RE.match(value):
            ap.error(f"--{name} must look like 2019-11-24 or '2019-11-24 12:00:00'")
    if args.rate <= 0 or args.speedup <= 0:
        ap.error("--rate and --speedup must be > 0")
    if args.skip_rows < 0 or args.max_events < 0:
        ap.error("--skip-rows and --max-events must be >= 0")
    if not os.path.exists(args.input):
        ap.error(f"input not found: {args.input}")
    return args


def make_producer(bootstrap: str):
    from confluent_kafka import Producer     # imported here so unit tests don't need it
    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,           # no duplicates or reordering on internal retries
        "acks": "all",
        "linger.ms": 5,
        "compression.type": "lz4",
        "client.id": "rees46-replayer",
    })


def main(argv=None) -> int:
    args = parse_args(argv)
    replayer = Replayer(args, make_producer(args.bootstrap))
    signal.signal(signal.SIGINT, replayer.request_stop)
    signal.signal(signal.SIGTERM, replayer.request_stop)
    return replayer.run()


if __name__ == "__main__":
    sys.exit(main())
