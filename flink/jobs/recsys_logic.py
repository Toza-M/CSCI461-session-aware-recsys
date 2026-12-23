"""Pure logic of the streaming recommender (owner: Member 3).

Nothing here imports PyFlink or Redis, so every function can be unit-tested in milliseconds
(flink/jobs/tests/). stream_job.py only wires these functions into Flink operators.

Contract references (docs/CONTRACT.md):
  section 2  the Kafka event we receive
  section 4  event weights      (config/model.yml: event_weights)
  section 5  Redis keys, the rec:session snapshot, the candidate score (score_weights)
  Q5         the silver cleaning rules, which Flink applies to live events too
"""
import json
import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------- settings

EVENT_TYPES = ("view", "cart", "purchase")
SCORE_COMPONENTS = ("als", "session_similarity", "co_view", "popularity")


@dataclass
class Settings:
    """Every tunable value of the job. Shared model numbers come from config/model.yml;
    addresses and stream-only settings come from environment variables (CONTRACT.md section 8)."""
    # from config/model.yml
    event_weights: Dict[str, float]
    score_weights: Dict[str, float]
    top_k: int                     # session.recommendations_top_k
    ttl_seconds: int               # session.ttl_seconds (EX of rec:session:*)
    # addresses (contract env vars; the defaults equal the compose values)
    kafka_bootstrap: str = "kafka:9092"
    kafka_topic: str = "shop-events"
    kafka_group_id: str = "flink-recsys"
    kafka_start: str = "committed"         # committed (then earliest) | earliest | latest
    redis_host: str = "redis"
    redis_port: int = 6379
    model_version_key: str = "model:version"   # PROPOSED, see docs/stream-questions.md
    # stream behaviour
    watermark_delay_ms: int = 5000         # bounded out-of-orderness
    watermark_idle_ms: int = 30000         # a Kafka split with no data for this long is "idle"
    session_gap_ms: int = 30 * 60 * 1000   # clear the session state after 30 min without events
    history_size: int = 20                 # events kept per session
    dedup_max_ids: int = 100               # event_ids kept per session for de-duplication
    co_view_items: int = 5                 # most recent distinct items whose cand:item:* we read
    recency_decay: float = 0.8             # weight of the k-th most recent item = decay ** k
    filter_viewed: bool = True             # never recommend an item already viewed in the session
    # reliability
    parallelism: int = 2
    checkpoint_interval_ms: int = 30000
    checkpoint_dir: str = "file:///opt/flink/checkpoints"
    restart_attempts: int = 20
    restart_delay_ms: int = 10000
    redis_retries: int = 3
    redis_retry_delay_ms: int = 500
    # PyFlink buffering. Flink's own defaults (100000 records / 1000 ms) gave about 7 s of delay
    # at 100 events/s; 500 records / 50 ms gave about 0.4 s (docs/stream-guide.md).
    python_bundle_size: int = 500
    python_bundle_time_ms: int = 50


def read_yaml(path: str) -> dict:
    """Read a YAML file with PyYAML (laptop) or ruamel.yaml (the Flink image ships only ruamel)."""
    with open(path, encoding="utf-8") as f:
        text = f.read()
    try:
        import yaml
        return yaml.safe_load(text)
    except ImportError:
        from ruamel.yaml import YAML
        return YAML(typ="safe").load(text)


def load_settings(model_config: Optional[str] = None, env: Optional[dict] = None) -> Settings:
    """Build Settings from config/model.yml plus environment variables."""
    env = os.environ if env is None else env
    model = read_yaml(model_config or env.get("MODEL_CONFIG", "/opt/recsys/config/model.yml"))

    event_weights = {t: float(model["event_weights"][t]) for t in EVENT_TYPES}
    score_weights = {c: float(model["score_weights"][c]) for c in SCORE_COMPONENTS}

    def get(name, default, cast=str):
        value = env.get(name)
        if value is None or value == "":
            return default
        if cast is bool:
            return value.strip().lower() in ("1", "true", "yes")
        return cast(value)

    d = Settings(event_weights={}, score_weights={}, top_k=0, ttl_seconds=0)  # only for the defaults
    return Settings(
        event_weights=event_weights,
        score_weights=score_weights,
        top_k=int(model["session"]["recommendations_top_k"]),
        ttl_seconds=int(model["session"]["ttl_seconds"]),
        kafka_bootstrap=get("KAFKA_BOOTSTRAP", d.kafka_bootstrap),
        kafka_topic=get("KAFKA_TOPIC", d.kafka_topic),
        kafka_group_id=get("KAFKA_GROUP_ID", d.kafka_group_id),
        kafka_start=get("KAFKA_START", d.kafka_start),
        redis_host=get("REDIS_HOST", d.redis_host),
        redis_port=get("REDIS_PORT", d.redis_port, int),
        model_version_key=get("MODEL_VERSION_KEY", d.model_version_key),
        watermark_delay_ms=get("WATERMARK_DELAY_MS", d.watermark_delay_ms, int),
        watermark_idle_ms=get("WATERMARK_IDLE_MS", d.watermark_idle_ms, int),
        session_gap_ms=get("SESSION_GAP_MS", d.session_gap_ms, int),
        history_size=get("HISTORY_SIZE", d.history_size, int),
        dedup_max_ids=get("DEDUP_MAX_IDS", d.dedup_max_ids, int),
        co_view_items=get("CO_VIEW_ITEMS", d.co_view_items, int),
        recency_decay=get("RECENCY_DECAY", d.recency_decay, float),
        filter_viewed=get("FILTER_VIEWED", d.filter_viewed, bool),
        parallelism=get("PARALLELISM", d.parallelism, int),
        checkpoint_interval_ms=get("CHECKPOINT_INTERVAL_MS", d.checkpoint_interval_ms, int),
        checkpoint_dir=get("CHECKPOINT_DIR", d.checkpoint_dir),
        restart_attempts=get("RESTART_ATTEMPTS", d.restart_attempts, int),
        restart_delay_ms=get("RESTART_DELAY_MS", d.restart_delay_ms, int),
        redis_retries=get("REDIS_RETRIES", d.redis_retries, int),
        redis_retry_delay_ms=get("REDIS_RETRY_DELAY_MS", d.redis_retry_delay_ms, int),
        python_bundle_size=get("PYTHON_BUNDLE_SIZE", d.python_bundle_size, int),
        python_bundle_time_ms=get("PYTHON_BUNDLE_TIME_MS", d.python_bundle_time_ms, int),
    )


# ---------------------------------------------------------------------------- 1. parse and validate

def _is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def parse_event(raw: str) -> Tuple[Optional[dict], str]:
    """Turn one Kafka message into an event dict, or (None, reason) if it must be rejected.

    Checks the fields the job needs (CONTRACT.md section 2) and the silver cleaning rules (Q5):
    time, type, product, user and session present; type is view/cart/purchase; price present
    and >= 0 (price 0 is kept).
    """
    try:
        ev = json.loads(raw)
    except (TypeError, ValueError):
        return None, "not JSON"
    if not isinstance(ev, dict):
        return None, "not a JSON object"
    if not isinstance(ev.get("event_id"), str) or not ev["event_id"]:
        return None, "missing event_id"
    for name in ("event_ts", "product_id", "user_id", "sent_at"):
        if not _is_int(ev.get(name)):
            return None, "missing or non-integer " + name
    if ev.get("event_type") not in EVENT_TYPES:
        return None, "unknown event_type"
    if not isinstance(ev.get("user_session"), str) or not ev["user_session"].strip():
        return None, "missing user_session"
    price = ev.get("price")
    if not (isinstance(price, (int, float)) and not isinstance(price, bool)) or price < 0:
        return None, "missing or negative price"
    return ev, ""


# ---------------------------------------------------------------------------- 2. session state

@dataclass
class SessionState:
    """Everything Flink remembers about one session (one key). Kept small on purpose."""
    user_id: int
    started_ts: int = 0                                  # event_ts of the session's first event
    seen_ids: List[str] = field(default_factory=list)   # recent event_ids, oldest first (dedup)
    history: List[Tuple[int, str]] = field(default_factory=list)  # (product_id, event_type), oldest first
    purchased: List[int] = field(default_factory=list)  # products bought in this session
    last_event_id: str = ""
    last_sent_at: int = 0
    last_event_ts: int = 0
    timer_ts: int = 0                                    # the session-end timer currently set


def session_decision(state: Optional[SessionState], event_ts: int, watermark: int, gap_ms: int) -> str:
    """Decide what an event means for its session, using EVENT TIME only.

    "late" -> drop it: it belongs to a session that is already over
              (no state and older than watermark - gap, or older than the current session's start)
    "new"  -> start a fresh session state (no state yet, or more than `gap_ms` after the last event)
    "same" -> add it to the current session

    The answer depends only on event times, never on whether the cleanup timer has fired yet,
    so the same input always gives the same snapshots (needed for replays and restarts)."""
    if state is None:
        return "late" if event_ts < watermark - gap_ms else "new"
    if event_ts < state.started_ts:
        return "late"
    if event_ts > state.last_event_ts + gap_ms:
        return "new"
    return "same"


def new_session(ev: dict) -> SessionState:
    return SessionState(user_id=ev["user_id"], started_ts=ev["event_ts"])


def add_event(state: SessionState, ev: dict, s: Settings) -> bool:
    """Add an accepted event to the session. Returns False (and changes nothing) for a duplicate."""
    if ev["event_id"] in state.seen_ids:
        return False
    state.seen_ids.append(ev["event_id"])
    del state.seen_ids[:-s.dedup_max_ids]               # keep only the newest N ids

    state.history.append((ev["product_id"], ev["event_type"]))
    del state.history[:-s.history_size]                 # keep only the newest N events

    if ev["event_type"] == "purchase" and ev["product_id"] not in state.purchased:
        state.purchased.append(ev["product_id"])
        del state.purchased[:-s.history_size]

    state.last_event_id = ev["event_id"]
    state.last_sent_at = ev["sent_at"]
    state.last_event_ts = max(state.last_event_ts, ev["event_ts"])
    return True


def recent_items(state: SessionState, s: Settings) -> List[Tuple[int, float]]:
    """The session's most recent distinct products with a weight, newest first.

    weight = (largest event weight of that product in the session) * recency_decay ** k,
    where k = 0 for the newest product. So a carted item counts more than a viewed one,
    and recent items count more than old ones.
    """
    best_weight: Dict[int, float] = {}
    order: List[int] = []
    for product_id, event_type in reversed(state.history):       # newest first
        w = s.event_weights[event_type]
        if product_id not in best_weight:
            order.append(product_id)
            best_weight[product_id] = w
        else:
            best_weight[product_id] = max(best_weight[product_id], w)
    order = order[:s.co_view_items]
    return [(p, best_weight[p] * (s.recency_decay ** k)) for k, p in enumerate(order)]


# ---------------------------------------------------------------------------- 3. scoring

def zset_to_dict(pairs) -> Dict[int, float]:
    """Redis ZREVRANGE ... WITHSCORES result [(member, score), ...] -> {product_id: score}.
    Members are product ids written as decimal strings (CONTRACT.md section 5)."""
    out = {}
    for member, score in pairs or []:
        try:
            out[int(member)] = float(score)
        except (TypeError, ValueError):
            continue                                   # skip a malformed member, never crash
    return out


def scale_to_one(values: Dict[int, float]) -> Dict[int, float]:
    """Divide every value by the maximum, so the best item gets 1.0 (CONTRACT.md section 5)."""
    top = max(values.values(), default=0.0)
    if top <= 0:
        return {k: 0.0 for k in values}
    return {k: v / top for k, v in values.items()}


def combine_co_view(seed_lists: List[Tuple[float, Dict[int, float]]]) -> Dict[int, float]:
    """Co-view signal: sum over the session's recent items of (item weight * scaled cand:item score).

    Each cand:item list is first scaled to [0, 1] so a very popular seed item does not
    drown the others."""
    total: Dict[int, float] = {}
    for seed_weight, candidates in seed_lists:
        for product_id, score in scale_to_one(candidates).items():
            total[product_id] = total.get(product_id, 0.0) + seed_weight * score
    return total


def score_candidates(als: Dict[int, float], session_similarity: Dict[int, float],
                     co_view: Dict[int, float], popularity: Dict[int, float],
                     weights: Dict[str, float]) -> Dict[int, float]:
    """score = w_als*als + w_sim*session_similarity + w_co*co_view + w_pop*popularity.

    Each component is scaled to [0, 1] within this candidate list and is 0 when the item has
    no such score. The candidates are the union of all four lists."""
    parts = {
        "als": scale_to_one(als),
        "session_similarity": scale_to_one(session_similarity),
        "co_view": scale_to_one(co_view),
        "popularity": scale_to_one(popularity),
    }
    candidates = set(als) | set(session_similarity) | set(co_view) | set(popularity)
    return {p: sum(weights[c] * parts[c].get(p, 0.0) for c in SCORE_COMPONENTS) for p in candidates}


def recommend(state: SessionState, als: Dict[int, float], seed_lists, popular: Dict[int, float],
              s: Settings) -> List[dict]:
    """Top-K items for the session, best first.

    - session_similarity is empty (0 for every item) until open question Q3 is answered.
    - Items purchased in the session are always removed; items viewed are removed if
      filter_viewed is on.
    - Ties are broken by product_id so the result is deterministic (same input -> same output).
    """
    co_view = combine_co_view(seed_lists)
    scores = score_candidates(als, {}, co_view, popular, s.score_weights)

    exclude = set(state.purchased)
    if s.filter_viewed:
        exclude |= {p for p, _ in state.history}

    ranked = sorted((p for p in scores if p not in exclude), key=lambda p: (-scores[p], p))
    return [{"product_id": p, "score": round(scores[p], 6)} for p in ranked[:s.top_k]]


# ---------------------------------------------------------------------------- 4. the snapshot

def build_snapshot(session_id: str, items: List[dict], model_version: str,
                   state: SessionState, written_at: int) -> dict:
    """The value of rec:session:{session_id} (contracts/session_recommendation.schema.json)."""
    return {
        "session_id": session_id,
        "items": items,
        "model_version": model_version,
        "last_event_id": state.last_event_id,
        "last_sent_at": state.last_sent_at,
        "written_at": written_at,
    }


def snapshot_key(session_id: str) -> str:
    return "rec:session:" + session_id
