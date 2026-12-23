"""Unit tests for flink/jobs/recsys_logic.py. No Flink, Kafka, Redis or Docker needed.

Run from the project folder:  python -m pytest flink/jobs/tests -q
(needs pytest, PyYAML and jsonschema: pip install -r requirements-dev.txt)
"""
import json
import os
import sys

from jsonschema import Draft202012Validator

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
sys.path.insert(0, os.path.join(HERE, ".."))
import recsys_logic as rl  # noqa: E402

SETTINGS = rl.load_settings(os.path.join(ROOT, "config", "model.yml"), env={})


def event(event_id, product_id, event_type="view", ts=1_000_000, sent_at=5_000, **extra):
    ev = {"event_id": event_id, "event_time": "2019-11-24 00:00:00 UTC", "event_ts": ts,
          "event_type": event_type, "product_id": product_id, "category_id": 1,
          "category_code": None, "brand": None, "price": 10.0, "user_id": 42,
          "user_session": "s1", "sent_at": sent_at}
    ev.update(extra)
    return ev


# ------------------------------------------------------------------ settings come from model.yml
def test_settings_read_from_model_yml_and_env():
    assert SETTINGS.event_weights == {"view": 1.0, "cart": 3.0, "purchase": 5.0}
    assert SETTINGS.score_weights == {"als": 0.35, "session_similarity": 0.35, "co_view": 0.2, "popularity": 0.1}
    assert SETTINGS.top_k == 10 and SETTINGS.ttl_seconds == 1800
    s = rl.load_settings(os.path.join(ROOT, "config", "model.yml"),
                         env={"KAFKA_BOOTSTRAP": "x:1", "HISTORY_SIZE": "7", "FILTER_VIEWED": "false"})
    assert s.kafka_bootstrap == "x:1" and s.history_size == 7 and s.filter_viewed is False


# ------------------------------------------------------------------ parsing and validation
def test_valid_event_is_accepted():
    with open(os.path.join(ROOT, "contracts", "examples", "event.valid.json"), encoding="utf-8") as f:
        raw = json.dumps({k: v for k, v in json.load(f).items() if not k.startswith("_")})
    ev, reason = rl.parse_event(raw)
    assert ev is not None and reason == ""


def test_malformed_events_are_rejected_not_raised():
    good = event("tiny:1", 7)
    bad = {
        "not json": "{oops",
        "a list": "[1, 2]",
        "no event_id": json.dumps({**good, "event_id": ""}),
        "string product_id": json.dumps({**good, "product_id": "7"}),
        "bool user_id": json.dumps({**good, "user_id": True}),
        "unknown type": json.dumps({**good, "event_type": "remove_from_cart"}),
        "empty session": json.dumps({**good, "user_session": "  "}),
        "negative price": json.dumps({**good, "price": -1}),
        "missing price": json.dumps({k: v for k, v in good.items() if k != "price"}),
    }
    for name, raw in bad.items():
        ev, reason = rl.parse_event(raw)
        assert ev is None and reason, name
    assert rl.parse_event(json.dumps({**good, "price": 0}))[0] is not None   # price 0 is kept (Q5)


# ------------------------------------------------------------------ de-duplication and state caps
def test_duplicate_event_id_changes_nothing():
    st = rl.SessionState(user_id=42)
    assert rl.add_event(st, event("tiny:1", 7), SETTINGS) is True
    before = (list(st.seen_ids), list(st.history), st.last_event_id, st.last_sent_at)
    assert rl.add_event(st, event("tiny:1", 7, sent_at=9_999), SETTINGS) is False
    assert (st.seen_ids, st.history, st.last_event_id, st.last_sent_at) == before


def test_state_is_capped():
    st = rl.SessionState(user_id=42)
    for i in range(1, 251):
        rl.add_event(st, event("f:%d" % i, i, ts=i), SETTINGS)
    assert len(st.history) == SETTINGS.history_size == 20
    assert len(st.seen_ids) == SETTINGS.dedup_max_ids == 100
    assert st.history[-1] == (250, "view") and st.seen_ids[-1] == "f:250"
    assert st.last_event_id == "f:250" and st.last_event_ts == 250


def test_recent_items_weight_by_event_type_and_recency():
    st = rl.SessionState(user_id=42)
    rl.add_event(st, event("f:1", 100, "view"), SETTINGS)
    rl.add_event(st, event("f:2", 200, "view"), SETTINGS)
    rl.add_event(st, event("f:3", 100, "cart"), SETTINGS)      # 100 again, now carted
    items = rl.recent_items(st, SETTINGS)
    assert items == [(100, 3.0), (200, 1.0 * 0.8)]              # newest first, cart weight 3


# ------------------------------------------------------------------ which session does an event belong to?
GAP = 30 * 60 * 1000
MIN = 60 * 1000


def test_session_decision_rules():
    st = rl.new_session(event("f:1", 1, ts=100 * MIN))
    rl.add_event(st, event("f:1", 1, ts=100 * MIN), SETTINGS)
    rl.add_event(st, event("f:2", 2, ts=110 * MIN), SETTINGS)
    wm = 111 * MIN
    assert rl.session_decision(None, 200 * MIN, wm, GAP) == "new"          # first event of a session
    assert rl.session_decision(None, 50 * MIN, wm, GAP) == "late"          # closed long ago
    assert rl.session_decision(st, 115 * MIN, wm, GAP) == "same"           # 5 min after the last event
    assert rl.session_decision(st, 141 * MIN, wm, GAP) == "new"            # 31 min pause -> new session
    assert rl.session_decision(st, 99 * MIN, wm, GAP) == "late"            # before this session started


def run_events(events, timer_fires_at=None):
    """Tiny stand-in for the Flink operator: returns the final session history.
    timer_fires_at = index after which the cleanup timer clears the state (simulates the race)."""
    state, wm = None, 0
    for i, ev in enumerate(events):
        decision = rl.session_decision(state, ev["event_ts"], wm, GAP)
        if decision == "late":
            continue
        if decision == "new":
            state = rl.new_session(ev)
        rl.add_event(state, ev, SETTINGS)
        wm = max(wm, ev["event_ts"] - 5000)
        if timer_fires_at == i:
            state, wm = None, state.last_event_ts + GAP                       # timer fired, state cleared
    return state.history


def test_result_does_not_depend_on_when_the_timer_fires():
    e1, e2 = event("f:1", 1, ts=100 * MIN), event("f:2", 2, ts=101 * MIN)
    e3, e4 = event("f:3", 3, ts=140 * MIN), event("f:4", 4, ts=141 * MIN)     # after a 39 min pause
    once = [e1, e2, e3, e4]
    with_duplicates = [e1, e1, e2, e3, e2, e4, e3]                         # a 2nd replayer, a bit behind
    expected = [(3, "view"), (4, "view")]                                  # only the new session
    assert run_events(once) == expected                                    # timer has not fired
    assert run_events(once, timer_fires_at=1) == expected                  # timer fired before e3
    assert run_events(with_duplicates) == expected
    assert run_events(with_duplicates, timer_fires_at=2) == expected


# ------------------------------------------------------------------ scoring
def test_scale_to_one():
    assert rl.scale_to_one({1: 2.0, 2: 4.0}) == {1: 0.5, 2: 1.0}
    assert rl.scale_to_one({1: 0.0}) == {1: 0.0}
    assert rl.scale_to_one({}) == {}


def test_score_formula_uses_model_yml_weights():
    scores = rl.score_candidates(als={1: 10.0, 2: 5.0}, session_similarity={},
                                 co_view={2: 3.0}, popularity={1: 100.0, 3: 50.0},
                                 weights=SETTINGS.score_weights)
    assert abs(scores[1] - (0.35 * 1.0 + 0.10 * 1.0)) < 1e-9
    assert abs(scores[2] - (0.35 * 0.5 + 0.20 * 1.0)) < 1e-9
    assert abs(scores[3] - (0.10 * 0.5)) < 1e-9


def test_co_view_lists_are_scaled_per_seed():
    combined = rl.combine_co_view([(1.0, {5: 100.0, 6: 50.0}), (0.5, {6: 2.0})])
    assert combined == {5: 1.0, 6: 0.5 + 0.5}


def test_popularity_fallback_for_new_unknown_session():
    st = rl.SessionState(user_id=42)
    rl.add_event(st, event("f:1", 999), SETTINGS)            # an item with no cand:item list
    items = rl.recommend(st, als={}, seed_lists=[(1.0, {})], popular={1: 30.0, 2: 20.0, 3: 10.0}, s=SETTINGS)
    assert [i["product_id"] for i in items] == [1, 2, 3]
    assert items[0]["score"] == 0.1                           # only the popularity component


def test_purchased_and_viewed_items_are_not_recommended():
    st = rl.SessionState(user_id=42)
    rl.add_event(st, event("f:1", 1, "view"), SETTINGS)
    rl.add_event(st, event("f:2", 2, "purchase"), SETTINGS)
    popular = {1: 9.0, 2: 8.0, 3: 7.0}
    assert [i["product_id"] for i in rl.recommend(st, {}, [], popular, SETTINGS)] == [3]
    keep_viewed = rl.load_settings(os.path.join(ROOT, "config", "model.yml"), env={"FILTER_VIEWED": "false"})
    assert [i["product_id"] for i in rl.recommend(st, {}, [], popular, keep_viewed)] == [1, 3]


def test_top_k_sorted_and_deterministic():
    st = rl.SessionState(user_id=42)
    rl.add_event(st, event("f:1", 1000), SETTINGS)
    popular = {p: 1.0 for p in range(1, 30)}                 # all tied
    items = rl.recommend(st, {}, [], popular, SETTINGS)
    assert len(items) == 10
    assert [i["product_id"] for i in items] == list(range(1, 11))   # ties broken by product_id
    assert items == rl.recommend(st, {}, [], popular, SETTINGS)


def test_zset_parsing_skips_bad_members():
    assert rl.zset_to_dict([("12", 3.0), ("abc", 1.0), (b"7", "2")]) == {12: 3.0, 7: 2.0}


# ------------------------------------------------------------------ the snapshot matches the contract
def test_snapshot_validates_against_contract_schema():
    with open(os.path.join(ROOT, "contracts", "session_recommendation.schema.json"), encoding="utf-8") as f:
        validator = Draft202012Validator(json.load(f))
    st = rl.SessionState(user_id=42)
    rl.add_event(st, event("tiny:56", 1, "view", sent_at=1796698637068), SETTINGS)
    items = rl.recommend(st, als={5: 1.0}, seed_lists=[(1.0, {6: 2.0})], popular={7: 3.0}, s=SETTINGS)
    snap = rl.build_snapshot("s1", items, "als_20261208_1430", st, 1796698637312)
    errors = [e.message for e in validator.iter_errors(json.loads(json.dumps(snap)))]
    assert errors == []
    assert snap["last_event_id"] == "tiny:56" and snap["last_sent_at"] == 1796698637068
    assert rl.snapshot_key("s1") == "rec:session:s1"
