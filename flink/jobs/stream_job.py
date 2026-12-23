"""Flink streaming job: live session recommendations (owner: Member 3).

Kafka shop-events (event time + watermarks per partition) -> parse and validate -> key by
session -> session state, de-duplication and scoring -> Redis rec:session:{session_id}

    Kafka SQL table ─► ParseAndValidate ─► key_by(user_session) ─► SessionRecommender ─► RedisSnapshotWriter
    (event_ts, watermark)   │ malformed                               (state, timer,  │      (SET ... EX 1800)
                            ▼ (side output, log)                       Redis reads)   ▼ late events (log)

All the logic lives in recsys_logic.py (plain Python, unit-tested). This file only connects
it to Flink. Settings: config/model.yml and environment variables (docs/stream-guide.md).

Submit (from the project folder):
  docker compose exec flink-jobmanager flink run -d -py /opt/flink/jobs/stream_job.py
"""
import json
import logging
import os
import time

import redis
from pyflink.common import Configuration, Types
from pyflink.common.restart_strategy import RestartStrategies
from pyflink.datastream import CheckpointingMode, OutputTag, StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointCleanup
from pyflink.datastream.functions import KeyedProcessFunction, ProcessFunction, RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.table import StreamTableEnvironment

import recsys_logic as rl

HERE = os.path.dirname(os.path.abspath(__file__))
log = logging.getLogger("stream_job")

# Malformed messages leave the main stream through this side output (they never crash the job).
MALFORMED = OutputTag("malformed", Types.STRING())
# Late events of already-closed sessions are logged through this side output (and counted).
LATE = OutputTag("late", Types.STRING())


# ---------------------------------------------------------------------------- Redis helper

class RedisClient:
    """One Redis connection per Flink task, with a few retries before giving up.

    If Redis stays down, the exception fails the task, and Flink's restart strategy restarts
    the job from the last checkpoint."""

    def __init__(self, s: rl.Settings):
        self.s = s
        self.conn = redis.Redis(host=s.redis_host, port=s.redis_port, decode_responses=True,
                                socket_timeout=5, socket_connect_timeout=5)

    def run(self, action):
        """Call action(connection), retrying on connection errors."""
        for attempt in range(1, self.s.redis_retries + 1):
            try:
                return action(self.conn)
            except (redis.ConnectionError, redis.TimeoutError) as exc:
                if attempt == self.s.redis_retries:
                    raise
                log.warning("Redis error (%s), retry %d/%d", exc, attempt, self.s.redis_retries)
                time.sleep(self.s.redis_retry_delay_ms / 1000.0)

    def close(self):
        self.conn.close()


# ---------------------------------------------------------------------------- operators

class ParseAndValidate(ProcessFunction):
    """Kafka string -> event dict. Bad messages go to the MALFORMED side output and are counted."""

    def open(self, runtime_context: RuntimeContext):
        self.malformed = runtime_context.get_metrics_group().counter("malformed_events")

    def process_element(self, value, ctx):
        event, reason = rl.parse_event(value)
        if event is None:
            self.malformed.inc()
            yield MALFORMED, "%s: %s" % (reason, str(value)[:300])
        else:
            yield event


class SessionRecommender(KeyedProcessFunction):
    """Runs once per event of a session (the key is user_session).

    1. Event of a session that is already over -> drop and count it ("late").
       More than 30 min after the session's last event -> start a new session state.
       (rl.session_decision decides from event times only, so results are repeatable.)
    2. Duplicate event_id -> drop and count it (the snapshot stays the same).
    3. Otherwise update the session state, move the session-end timer, read the candidates
       from Redis, score them and emit the snapshot (written to Redis by the next operator).
    """

    def __init__(self, s: rl.Settings):
        self.s = s

    def open(self, runtime_context: RuntimeContext):
        self.state = runtime_context.get_state(
            ValueStateDescriptor("session", Types.PICKLED_BYTE_ARRAY()))
        metrics = runtime_context.get_metrics_group()
        self.accepted = metrics.counter("accepted_events")
        self.duplicates = metrics.counter("duplicate_events")
        self.late = metrics.counter("late_events_dropped")
        self.no_model = metrics.counter("skipped_no_model_version")
        self.sessions_closed = metrics.counter("sessions_closed")
        self.redis = RedisClient(self.s)

    def close(self):
        self.redis.close()

    def process_element(self, event, ctx):
        state = self.state.value()
        watermark = ctx.timer_service().current_watermark()

        # 1. Which session does this event belong to? (for example, the same file replayed again
        #    gives "late"; a user who comes back after a 40-minute pause gives "new")
        decision = rl.session_decision(state, event["event_ts"], watermark, self.s.session_gap_ms)
        if decision == "late":
            self.late.inc()
            yield LATE, "late (watermark - event_ts = %d ms): %s session %s" % (
                watermark - event["event_ts"], event["event_id"], event["user_session"])
            return
        if decision == "new":
            if state is not None and state.timer_ts:
                ctx.timer_service().delete_event_time_timer(state.timer_ts)   # old session's timer
            state = rl.new_session(event)

        # 2. De-duplication on event_id.
        if not rl.add_event(state, event, self.s):
            self.duplicates.inc()
            return
        self.accepted.inc()

        # 3a. Session-end timer: 30 min (event time) after the newest event. Move it forward.
        new_timer = state.last_event_ts + self.s.session_gap_ms
        if new_timer != state.timer_ts:
            if state.timer_ts:
                ctx.timer_service().delete_event_time_timer(state.timer_ts)
            ctx.timer_service().register_event_time_timer(new_timer)
            state.timer_ts = new_timer
        self.state.update(state)

        # 3b. Read all candidates in one Redis round trip (a pipeline).
        seeds = rl.recent_items(state, self.s)

        def read(conn):
            p = conn.pipeline(transaction=False)
            p.get(self.s.model_version_key)
            p.zrevrange("cand:user:%d" % state.user_id, 0, -1, withscores=True)
            for product_id, _ in seeds:
                p.zrevrange("cand:item:%d" % product_id, 0, -1, withscores=True)
            p.zrevrange("popular", 0, -1, withscores=True)
            return p.execute()

        results = self.redis.run(read)
        model_version, als_raw, item_raws, popular_raw = results[0], results[1], results[2:-1], results[-1]

        # Q6: without a loaded model there is no model_version, so write nothing (the API falls back).
        if not model_version:
            self.no_model.inc()
            return

        seed_lists = [(w, rl.zset_to_dict(raw)) for (_, w), raw in zip(seeds, item_raws)]
        items = rl.recommend(state, rl.zset_to_dict(als_raw), seed_lists, rl.zset_to_dict(popular_raw), self.s)
        yield rl.build_snapshot(event["user_session"], items, model_version, state, written_at=0)

    def on_timer(self, timestamp, ctx):
        """The watermark passed the session end: forget the session (state never grows forever)."""
        state = self.state.value()
        if state is not None and timestamp >= state.last_event_ts + self.s.session_gap_ms:
            self.state.clear()
            self.sessions_closed.inc()
        return []                       # PyFlink needs an iterable; a closed session emits nothing


class RedisSnapshotWriter(ProcessFunction):
    """SET rec:session:{id} <json> EX ttl. A full snapshot with one SET, so writing it twice
    gives the same value (only written_at changes). Emits nothing."""

    def __init__(self, s: rl.Settings):
        self.s = s

    def open(self, runtime_context: RuntimeContext):
        self.redis = RedisClient(self.s)
        self.written = runtime_context.get_metrics_group().counter("snapshots_written")

    def close(self):
        self.redis.close()

    def process_element(self, snapshot, ctx):
        snapshot["written_at"] = int(time.time() * 1000)        # wall clock just before the SET
        value = json.dumps(snapshot, separators=(",", ":"))
        key = rl.snapshot_key(snapshot["session_id"])
        self.redis.run(lambda conn: conn.set(key, value, ex=self.s.ttl_seconds))
        self.written.inc()
        return iter(())                                          # nothing goes downstream


# ---------------------------------------------------------------------------- wiring

STARTUP_MODE = {
    "committed": "group-offsets",     # continue where this consumer group stopped (new group: earliest)
    "earliest": "earliest-offset",
    "latest": "latest-offset",
}

# The Kafka source is a Flink SQL table so that event time and watermarks are computed INSIDE
# the Kafka source, once per partition. (A watermark added after the source is computed per
# reader task; under load one partition can then run hours of event time ahead of another, and
# new sessions on the slow partition look "late".) Each message is kept as one raw string,
# `msg`; only event_ts is read from it here. Full parsing and validation happen in Python.
KAFKA_TABLE_SQL = """
CREATE TABLE kafka_events (
  msg STRING,
  event_time AS TO_TIMESTAMP_LTZ(COALESCE(TRY_CAST(JSON_VALUE(msg, '$.event_ts') AS BIGINT), 0), 3),
  WATERMARK FOR event_time AS event_time - INTERVAL '{delay_s:.3f}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '{topic}',
  'properties.bootstrap.servers' = '{bootstrap}',
  'properties.group.id' = '{group}',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = '{startup}',
  'format' = 'raw'
)
"""


def build(env: StreamExecutionEnvironment, s: rl.Settings):
    t_env = StreamTableEnvironment.create(env)
    # a partition with no data for this long does not hold the watermark back
    t_env.get_config().set("table.exec.source.idle-timeout", "%d ms" % s.watermark_idle_ms)
    t_env.execute_sql(KAFKA_TABLE_SQL.format(
        delay_s=s.watermark_delay_ms / 1000.0, topic=s.kafka_topic, bootstrap=s.kafka_bootstrap,
        group=s.kafka_group_id, startup=STARTUP_MODE[s.kafka_start]))

    # Table -> DataStream. Each record keeps event_time as its timestamp, and the watermarks
    # from the source come along. A malformed message gets event_time 1970 and is rejected below.
    raw = (t_env.to_data_stream(t_env.from_path("kafka_events"))
           .map(lambda row: row[0], output_type=Types.STRING()).name("kafka-message"))

    events = raw.process(ParseAndValidate(), output_type=Types.PICKLED_BYTE_ARRAY()).name("parse-and-validate")
    events.get_side_output(MALFORMED).map(lambda m: "MALFORMED " + m, output_type=Types.STRING()) \
          .name("malformed-log").print()

    snapshots = (events
                 .key_by(lambda e: e["user_session"], key_type=Types.STRING())
                 .process(SessionRecommender(s), output_type=Types.PICKLED_BYTE_ARRAY())
                 .name("session-recommender"))
    snapshots.get_side_output(LATE).map(lambda m: "LATE " + m, output_type=Types.STRING()) \
             .name("late-log").print()
    snapshots.process(RedisSnapshotWriter(s), output_type=Types.STRING()).name("redis-snapshot-writer")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    s = rl.load_settings()
    log.info("settings: %s", s)

    # PyFlink sends records to the Python worker in "bundles" and waits until a bundle is full
    # or this many ms have passed. Smaller bundles = lower delay, a little more overhead.
    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", s.python_bundle_size)
    config.set_integer("python.fn-execution.bundle.time", s.python_bundle_time_ms)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(s.parallelism)
    env.add_python_file(os.path.join(HERE, "recsys_logic.py"))      # ship the logic to the TaskManagers

    env.enable_checkpointing(s.checkpoint_interval_ms, CheckpointingMode.EXACTLY_ONCE)
    checkpoints = env.get_checkpoint_config()
    checkpoints.set_checkpoint_storage_dir(s.checkpoint_dir)
    # keep the last checkpoint when the job is cancelled, so it can be restarted from it (flink run -s)
    checkpoints.enable_externalized_checkpoints(ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION)
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(s.restart_attempts, s.restart_delay_ms))

    build(env, s)
    env.execute("session-recommender")


if __name__ == "__main__":
    main()
