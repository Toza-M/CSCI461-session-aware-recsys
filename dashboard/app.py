"""Dashboard (owner: Member 4): Live recommendations, System health, evaluation Results.

Talks to the API for recommendations (CONTRACT.md section 6). Two read-only exceptions:
  - Redis, only to SCAN a few rec:session:* key names for the "pick a recent session" helper
    (SCAN with COUNT, never KEYS *), see docs/serving-questions.md
  - the Flink REST API, for the job state, records processed and Kafka consumer lag
Results are read from CSV/PNG files in RESULTS_DIR (evaluation/results, mounted read-only).
Every outside source can be down: the page then shows a message instead of crashing.
"""
import html
import os
import time

import pandas as pd
import redis
import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://api:8000")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
FLINK_URL = os.getenv("FLINK_URL", "http://flink-jobmanager:8081")
RESULTS_DIR = os.getenv("RESULTS_DIR", "/app/results")
TIMEOUT_S = 3

st.set_page_config(page_title="Session-aware recommender", layout="wide")
st.title("Session-aware recommender")


# ------------------------------------------------------------------ data sources (never raise)

def api_get(path, **params):
    """(json, error): exactly one of them is None."""
    try:
        resp = requests.get(API_URL + path, params=params, timeout=TIMEOUT_S)
        body = resp.json()
        if resp.status_code != 200:
            return None, "HTTP %d: %s" % (resp.status_code, body.get("detail"))
        return body, None
    except (requests.RequestException, ValueError) as exc:
        return None, "API not reachable at %s (%s)" % (API_URL, exc.__class__.__name__)


@st.cache_resource
def redis_client():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
                       socket_timeout=TIMEOUT_S, socket_connect_timeout=TIMEOUT_S)


def recent_sessions(n=10):
    """A few session ids from Redis: one SCAN batch (COUNT 500), not the whole keyspace."""
    try:
        _, keys = redis_client().scan(cursor=0, match="rec:session:*", count=500)
        return sorted(k[len("rec:session:"):] for k in keys)[:n], None
    except redis.RedisError as exc:
        return [], "Redis not reachable (%s)" % exc.__class__.__name__


def flink_status():
    """dict with job name/state/records/snapshots/lag, or an error string."""
    try:
        jobs = requests.get(FLINK_URL + "/jobs/overview", timeout=TIMEOUT_S).json()["jobs"]
    except (requests.RequestException, ValueError, KeyError) as exc:
        return None, "Flink REST API not reachable at %s (%s)" % (FLINK_URL, exc.__class__.__name__)
    running = [j for j in jobs if j["state"] == "RUNNING"]
    if not running:
        return None, "No running Flink job (%d finished or cancelled jobs)" % len(jobs)
    job = running[0]
    try:
        detail = requests.get("%s/jobs/%s" % (FLINK_URL, job["jid"]), timeout=TIMEOUT_S).json()
        source, last = detail["vertices"][0], detail["vertices"][-1]
    except (requests.RequestException, ValueError, KeyError, IndexError) as exc:
        return None, "Flink job details not readable (%s)" % exc.__class__.__name__
    out = {"name": job["name"], "state": job["state"], "job_id": job["jid"],
           "running_for_s": job["duration"] // 1000,
           "events_in": last["metrics"]["read-records"],
           "snapshots_written": vertex_metric(job["jid"], last["id"], ".snapshots_written"),
           "kafka_lag": vertex_metric(job["jid"], source["id"], ".pendingRecords")}
    return out, None


def vertex_metric(job_id, vertex_id, suffix):
    """Sum over the parallel subtasks of the metric whose name ends with suffix (None if missing)."""
    base = "%s/jobs/%s/vertices/%s/subtasks/metrics" % (FLINK_URL, job_id, vertex_id)
    try:
        names = [m["id"] for m in requests.get(base, timeout=TIMEOUT_S).json() if m["id"].endswith(suffix)]
        if not names:
            return None
        values = requests.get(base, params={"get": names[0], "agg": "sum"}, timeout=TIMEOUT_S).json()
        return int(float(values[0]["sum"]))
    except (requests.RequestException, ValueError, KeyError, IndexError):
        return None


# ------------------------------------------------------------------ formatting

def format_delay(ms):
    """'841 ms' below one second, '27.8 s' above, thousands separators; '-' when unknown."""
    if ms is None:
        return "-"
    if abs(ms) < 1000:
        return "{:,} ms".format(int(ms))
    return "{:,.1f} s".format(ms / 1000.0)


def thousands(n):
    return "-" if n is None else "{:,}".format(n)


def format_utc(epoch_ms):
    return "-" if epoch_ms is None else time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(epoch_ms / 1000.0))


def info_card(label, value, tooltip, sub=None):
    """Small label + value that wraps instead of being cut off; the full value is in the tooltip."""
    sub_html = '<div style="font-size:0.75rem;opacity:0.7">%s</div>' % html.escape(sub) if sub else ""
    st.markdown(
        '<div title="%s" style="line-height:1.3">'
        '<div style="font-size:0.8rem;opacity:0.7">%s</div>'
        '<div style="font-size:1.05rem;font-family:monospace;overflow-wrap:anywhere;word-break:break-all">%s</div>'
        "%s</div>" % (html.escape(tooltip, quote=True), html.escape(label), html.escape(value), sub_html),
        unsafe_allow_html=True)


def items_table(items, show_ids):
    """(DataFrame, column_config) for the Live table: text left, numbers right, rounded."""
    rows = []
    for rank, item in enumerate(items, start=1):
        brand = item.get("brand")
        rows.append({
            "Rank": rank,
            "Product": item.get("name") or "Product %d" % item["product_id"],
            "Brand": brand[:1].upper() + brand[1:] if brand else "–",
            "Category": item.get("category") or "–",
            "Price": item.get("price"),
            "Score": item["score"],
            "product_id": str(item["product_id"]),         # text: ids never get thousands separators
        })
    df = pd.DataFrame(rows, columns=["Rank", "product_id", "Product", "Brand", "Category", "Price", "Score"])
    if not show_ids:
        df = df.drop(columns=["product_id"])
    best = max([i["score"] for i in items] + [0.0])
    config = {
        "Rank": st.column_config.NumberColumn("Rank", format="%d", width="small"),
        "Product": st.column_config.TextColumn("Product", help="Label from brand, category and latest price "
                                               "(REES46 has no product names)", width="medium"),
        "Brand": st.column_config.TextColumn("Brand"),
        "Category": st.column_config.TextColumn("Category", help="REES46 category_code"),
        "Price": st.column_config.NumberColumn("Price", format="$%.2f", help="Latest price seen"),
        "Score": st.column_config.ProgressColumn(
            "Score", format="%.3f" if best <= 10 else "%d", min_value=0.0, max_value=best or 1.0,
            help="score = blended rank signal, not a probability. Bar scaled to the best score in this list.",
            width="medium"),
        "product_id": st.column_config.TextColumn("product_id", width="small"),
    }
    return df, config


# ------------------------------------------------------------------ tabs

live, system, results = st.tabs(["Live", "System", "Results"])

with live:
    left, right = st.columns([1, 2])
    with left:
        sessions, err = recent_sessions()
        if err:
            st.warning(err)
        picked = st.selectbox("Pick a recent session", [""] + sessions,
                              help="A few session ids found in Redis (one SCAN batch)")
        typed = st.text_input("...or type a session id", value=st.query_params.get("session", ""),
                              help="Also accepted in the URL: ?session=<id>")
        session_id = typed.strip() or picked
        k = st.slider("k", 1, 10, 10)
        auto = st.toggle("Auto-refresh every 3 s", value=False)
        show_ids = st.checkbox("Show ids", value=False, help="Add the raw product_id column to the table")

    @st.fragment(run_every=3 if auto else None)
    def show_recommendations():
        if not session_id:
            st.info("Pick or type a session id.")
            return
        body, error = api_get("/recommendations/" + session_id, k=k)
        if error:
            st.error(error)
            return
        if body["source"] == "session":
            st.success("Personalised (session snapshot written by the stream job)")
        else:
            st.warning("Session not found or expired: showing popular items (fallback)")
        a, b, c = st.columns(3)
        with a:
            version = body["model_version"] or "-"
            info_card("Model version", version, "model_version = %s" % version)
        with b:
            delay = body["delay_ms"]
            info_card("Delay (written_at - last_sent_at)", format_delay(delay),
                      "raw delay_ms = %s" % ("null" if delay is None else delay))
        with c:
            event = body["last_event_id"] or "-"
            info_card("Last event", event, "last_event_id = %s, written_at = %s" % (event, body["written_at"]),
                      sub="written " + format_utc(body["written_at"]) if body["written_at"] else None)
        if str(body.get("model_version")).startswith("als_00000000"):
            st.caption("FAKE snapshot from scripts/seed_fake_snapshots.py")
        df, config = items_table(body["items"], show_ids)
        st.dataframe(df, hide_index=True, use_container_width=True, column_config=config)
        st.caption("score = blended rank signal, not a probability (bar scaled to the best score in this list)  ·  "
                   "updated %s" % time.strftime("%H:%M:%S"))

    with right:
        show_recommendations()

with system:
    @st.fragment(run_every=5)
    def show_system():
        a, b, c = st.columns(3)
        health, err = api_get("/health")
        with a:
            st.subheader("API")
            if err:
                st.error(err)
            else:
                st.success("ok")
                st.write("model_version:", health.get("model_version"))
        with b:
            st.subheader("Redis")
            try:
                info = redis_client().info()
                st.success("ok")
                st.write("keys: %s, memory: %s, evicted: %s"
                         % (thousands(redis_client().dbsize()), info["used_memory_human"], thousands(info["evicted_keys"])))
            except redis.RedisError as exc:
                st.error("not reachable (%s)" % exc.__class__.__name__)
        with c:
            st.subheader("Flink")
            status, err = flink_status()
            if err:
                st.warning(err)
            else:
                st.success("%s: %s" % (status["name"], status["state"]))
                st.write("events processed: %s" % thousands(status["events_in"]))
                st.write("snapshots written: %s" % thousands(status["snapshots_written"]))
                st.write("Kafka consumer lag: %s" % thousands(status["kafka_lag"]))
                st.caption("running for %s s" % thousands(status["running_for_s"]))
        st.caption("refreshes every 5 s - %s" % time.strftime("%H:%M:%S"))

    show_system()


def results_file(name):
    path = os.path.join(RESULTS_DIR, name)
    return path if os.path.exists(path) else None


with results:
    st.caption("Files from evaluation/results (see docs/serving-guide.md). Conditions: test_conditions.md.")
    st.subheader("Offline model comparison (test period, next-item)")
    path = results_file("model_comparison.csv")
    if path:
        st.dataframe(pd.read_csv(path), hide_index=True, use_container_width=True)
        if results_file("model_comparison.png"):
            st.image(results_file("model_comparison.png"))
    else:
        st.info("Not generated yet: run evaluation/model_comparison.py")

    st.subheader("Delay and throughput")
    path = results_file("delay_throughput.csv")
    if path:
        st.dataframe(pd.read_csv(path), hide_index=True, use_container_width=True)
        for png in ("delay_vs_rate.png", "throughput_vs_rate.png"):
            if results_file(png):
                st.image(results_file(png))
    else:
        st.info("Not generated yet: run scripts/run_delay_throughput_test.py")

    st.subheader("API latency")
    path = results_file("api_latency.csv")
    if path:
        st.dataframe(pd.read_csv(path), hide_index=True, use_container_width=True)
    else:
        st.info("Not generated yet: run scripts/load_test_api.py")

    path = results_file("test_conditions.md")
    if path:
        with st.expander("Test conditions"):
            with open(path, encoding="utf-8") as f:
                st.markdown(f.read())
