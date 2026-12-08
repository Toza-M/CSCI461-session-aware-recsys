"""Unit tests for the replayer. No Kafka or network needed.

Run:  python -m pytest replayer/tests      or      python replayer/tests/test_replay.py
"""
import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import replay  # noqa: E402

HEADER = ",".join(replay.COLUMNS)
GOOD = ["2019-10-01 00:00:05 UTC", "view", "3900821", "2053013552326770905", "",
        "", "33.20", "554748717", "9333dfbd-b87a-4708-9857-6336556b0fcc"]


def raises_malformed(fn, *args):
    try:
        fn(*args)
    except replay.MalformedRow:
        return True
    return False


# ------------------------------------------------------------------ row -> message
def test_types_and_nulls():
    ev = replay.row_to_event(GOOD, "tiny", 7)
    assert ev["product_id"] == 3900821 and isinstance(ev["product_id"], int)
    assert ev["category_id"] == 2053013552326770905 and isinstance(ev["category_id"], int)
    assert ev["user_id"] == 554748717 and isinstance(ev["user_id"], int)
    assert ev["price"] == 33.2 and isinstance(ev["price"], float)
    assert ev["category_code"] is None and ev["brand"] is None
    assert ev["event_time"] == "2019-10-01 00:00:05 UTC"          # original string kept
    assert ev["user_session"] == GOOD[8]
    assert "sent_at" not in ev


def test_non_empty_optional_fields_kept():
    row = list(GOOD)
    row[4], row[5] = "appliances.environment.water_heater", "aqua"
    ev = replay.row_to_event(row, "tiny", 1)
    assert ev["category_code"] == "appliances.environment.water_heater" and ev["brand"] == "aqua"


def test_event_ts_epoch_millis_utc():
    assert replay.parse_event_ts("1970-01-01 00:00:00 UTC") == 0
    assert replay.parse_event_ts("2019-10-01 00:00:05 UTC") == 1569888005000
    assert replay.row_to_event(GOOD, "tiny", 1)["event_ts"] == 1569888005000


def test_event_id_stable_and_unique_per_row():
    a = replay.row_to_event(GOOD, replay.source_name("data/sample/tiny.csv"), 42)
    b = replay.row_to_event(GOOD, replay.source_name("/data/sample/tiny.csv.gz"), 42)
    c = replay.row_to_event(GOOD, "tiny", 43)
    assert a["event_id"] == b["event_id"] == "tiny:42"            # same file+row -> same id
    assert c["event_id"] != a["event_id"]


def test_encode_adds_sent_at_and_category_id_survives_json():
    value = replay.encode_event(replay.row_to_event(GOOD, "tiny", 1), 1796692800123)
    msg = json.loads(value.decode("utf-8"))
    assert msg["sent_at"] == 1796692800123
    assert msg["category_id"] == 2053013552326770905              # 19 digits, no float rounding
    assert set(msg) == {"event_id", "event_time", "event_ts", "event_type", "product_id", "category_id",
                        "category_code", "brand", "price", "user_id", "user_session", "sent_at"}


def test_malformed_rows_raise():
    bad = {
        "too few columns": GOOD[:8],
        "too many columns": GOOD + ["x"],
        "bad product_id": GOOD[:2] + ["abc"] + GOOD[3:],
        "bad price": GOOD[:6] + ["12,5x"] + GOOD[7:],
        "bad event_time": ["2019-13-45 99:00:00 UTC"] + GOOD[1:],
        "short event_time": ["2019-10-01"] + GOOD[1:],
        "unknown event_type": GOOD[:1] + ["click"] + GOOD[2:],
        "not in contract": GOOD[:1] + ["remove_from_cart"] + GOOD[2:],
        "empty session": GOOD[:8] + [""],
    }
    for name, row in bad.items():
        assert raises_malformed(replay.row_to_event, row, "tiny", 1), name


# ------------------------------------------------------------------ pacing
def test_rate_pacing():
    assert replay.rate_offset(0, 100) == 0
    assert replay.rate_offset(100, 100) == 1.0
    assert replay.rate_offset(1500, 1000) == 1.5


def test_realtime_pacing():
    t0 = replay.parse_event_ts("2019-11-24 00:00:00 UTC")
    t1 = replay.parse_event_ts("2019-11-24 00:01:00 UTC")      # one minute of data later
    assert replay.realtime_offset(t0, t0, 60) == 0
    assert replay.realtime_offset(t0, t1, 60) == 1.0           # speedup 60: 1 min -> 1 s
    assert replay.realtime_offset(t0, t1, 1) == 60.0           # speedup 1: true real time
    assert replay.realtime_offset(t1, t0, 60) == 0.0           # earlier event: due now


def test_window():
    assert replay.in_window("2019-11-24 00:00:00 UTC", "2019-11-24", "2019-12-01")
    assert replay.in_window("2019-11-30 23:59:59 UTC", "2019-11-24", "2019-12-01")
    assert not replay.in_window("2019-11-23 23:59:59 UTC", "2019-11-24", "2019-12-01")
    assert not replay.in_window("2019-12-01 00:00:00 UTC", "2019-11-24", "2019-12-01")


# ------------------------------------------------------------------ main loop with a fake producer
class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, json.loads(value)))
        on_delivery(None, None)

    def poll(self, _timeout=0):
        return 0

    def flush(self, _timeout=0):
        return 0

    def __len__(self):
        return 0


def run_replayer(lines, *extra):
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "unit.csv")
        with open(path, "w", encoding="utf-8", newline="") as f:
            f.write(HEADER + "\n" + "\n".join(lines) + "\n")
        args = replay.parse_args(["--input", path, "--mode", "fast", "--run-id", "test", *extra])
        producer = FakeProducer()
        r = replay.Replayer(args, producer)
        rc = r.run()
        return rc, r, producer.sent


def test_malformed_row_is_skipped_not_fatal():
    good = ",".join(GOOD)
    lines = [good, "garbage,row", good.replace("3900821", "notanint"), good]
    rc, r, sent = run_replayer(lines)
    assert rc == 0
    assert [m["event_id"] for _, _, m in sent] == ["unit:1", "unit:4"]
    assert r.malformed == 2 and r.produced == 2 and r.last_row == 4


def test_skip_rows_and_max_events_resume_without_gaps():
    good = ",".join(GOOD)
    lines = [good] * 10
    _, r1, sent1 = run_replayer(lines, "--max-events", "4")
    _, r2, sent2 = run_replayer(lines, "--skip-rows", str(r1.last_row))
    ids = [m["event_id"] for _, _, m in sent1 + sent2]
    assert ids == [f"unit:{i}" for i in range(1, 11)]          # nothing lost, nothing doubled


def test_window_filters_rows_and_stops_at_end():
    def at(ts):
        return ",".join([ts] + GOOD[1:])
    lines = [at("2019-11-23 23:59:59 UTC"), at("2019-11-24 00:00:00 UTC"),
             at("2019-11-30 23:59:59 UTC"), at("2019-12-01 00:00:00 UTC"), at("2019-12-01 00:00:01 UTC")]
    rc, r, sent = run_replayer(lines, "--start", "2019-11-24", "--end", "2019-12-01")
    assert rc == 0
    assert [m["event_id"] for _, _, m in sent] == ["unit:2", "unit:3"]
    assert r.out_of_window == 1 and r.stop_reason == "end of window" and r.last_row == 3


def test_key_is_user_session_and_sent_at_set():
    _, _, sent = run_replayer([",".join(GOOD)])
    topic, key, msg = sent[0]
    assert topic == "shop-events" and key == GOOD[8].encode() and msg["sent_at"] > 0


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print(f"PASS {t.__name__}")
    print(f"{len(tests)} tests passed")
