# Stream processing study notes (Member 3)

Plain-English notes on the ideas behind the Flink job, with pointers to where each one appears
in the code. The full guide for teammates is [stream-guide.md](stream-guide.md).

## 1. Event time vs processing time

- **Processing time** is the clock of the machine when Flink handles an event.
- **Event time** is when the event really happened: here `event_ts`, the shopper's click in 2019.

We replay October and November 2019 at high speed, so the two clocks are completely different:
one hour of shopping passes in a few seconds. Everything about *sessions* (the 30-minute pause
that ends a session) must use event time, or a fast replay would cut every session into pieces
and a slow replay would never end one. Only `written_at` (for the delay) uses the wall clock.

In the code: the Kafka SQL table defines `event_time` from `event_ts` (`KAFKA_TABLE_SQL`
in `stream_job.py`).

## 2. Watermarks

Events do not arrive perfectly in order. A **watermark** is Flink's statement "I have now seen
everything up to time T". It moves forward with the events. Ours is "newest event time minus 5
seconds" (bounded out-of-orderness), computed **per Kafka partition**, and the overall watermark
is the minimum over partitions, so one slow partition holds it back instead of being left behind.

Event-time timers fire when the watermark passes them. If a partition has no data for 30 s it is
marked idle and stops holding the watermark back.

Two real bugs taught us this (both fixed, see [stream-questions.md](stream-questions.md) D4):

- In PyFlink, calling `with_idleness()` after `with_timestamp_assigner()` silently dropped our
  timestamp assigner, so Flink used the Kafka send time (December 2026) as event time.
- A watermark made *after* the Kafka source (one per reader task, each reading 2 partitions) ran
  hours ahead of one partition under load, so new sessions looked late. Making the watermark
  inside the source, per partition, fixed it.

## 3. Keyed state

`key_by(user_session)` sends every event of a session to the same parallel task, and Flink gives
each key its own private **state**. Our state per session is one small object
(`SessionState` in `recsys_logic.py`): the last 100 event ids, the last 20 events, purchased
items, first and last event time. Flink stores it and saves it in checkpoints; we never use a
Python dictionary of our own, which would be lost on a crash and would not scale out.

## 4. Timers

A **timer** asks Flink to call `on_timer` later. We set an event-time timer at "last event + 30
minutes". Each new event moves it forward. When the watermark passes it, the session is over and
we delete its state, so memory does not grow forever.

The timer only frees memory. *Which* session an event belongs to is decided from event times
alone (`session_decision`): a pause over 30 minutes starts a new session, and an event older than
the current session's start is late. Before this change, a session with a 32-minute pause was
split or not depending on whether the timer had already fired, and 2 of 2,764 sessions differed
between two runs of the same data.

## 5. Checkpoints and restarts

Every 30 s Flink takes a **checkpoint**: a consistent snapshot of all state *plus* the Kafka
offsets it has read up to, written to the `flink-checkpoints` volume. If a TaskManager dies, the
restart strategy (fixed delay: up to 20 attempts, 10 s apart) restarts the job; it loads the
last checkpoint and re-reads Kafka from the saved offsets. The events after the checkpoint are
processed a second time.

Tested: killing the TaskManager 31 s into a replay, the job restored checkpoint 1, re-read 9,271
events, and all 2,764 final snapshots were identical to a run without the crash.

## 6. Why the Redis write is idempotent

*Idempotent* means "doing it twice has the same effect as doing it once". After a restart some
events are processed twice, and replays send events twice, so every write must be safe to repeat:

- each write is a **full snapshot** with one `SET` (never "add one item to a list"), so a second
  write replaces the first instead of adding to it;
- the snapshot depends only on the session's events and the Redis candidates (ties are broken by
  `product_id`, so the order never changes);
- the state is restored from the checkpoint, and duplicate `event_id`s are ignored, so the
  re-processed events lead to the same state and the same snapshot.

Only `written_at` changes. This gives **exactly-once results** in Redis even though the Redis
write itself is "at least once".

## 7. Delay

`delay = written_at − last_sent_at`: from the replayer handing the newest event to Kafka until
Flink wrote the new recommendation. PyFlink sends records to its Python worker in batches
("bundles"); with Flink's default (up to 1 s per bundle, several Python steps in a row) the delay
was about 7 s even at 100 events/s. Bundles of at most 50 ms brought it to about 0.3 s.

## 8 likely TA questions

1. **Why event time and not processing time?** The replay is accelerated, so wall-clock time has
   nothing to do with when shoppers clicked. Session gaps and timers must follow the data's own
   time, or the result would depend on the replay speed.

2. **What is a watermark, and why 5 seconds?** A promise that no event older than T should still
   come. 5 s allows small disorder; the data arrives in order per session (Kafka keeps order per
   key), so more is not needed. Our recommendations do not wait for the watermark, so a larger value
   would only keep state a little longer.

3. **What happens to a late event?** If its session is already over (no state and older than
   watermark − 30 min, or older than the current session's start), it is dropped, logged and
   counted (`late_events_dropped`). Example: replaying the same file again; all 1,852 events were
   late and no snapshot changed.

4. **How do you handle duplicates?** The replayer gives each row a stable `event_id`. Each session
   keeps its last 100 ids; a repeated id is ignored. Test: two replayers sent every event twice:
   12,000 duplicates detected, snapshots identical to a single replay.

5. **What happens if a machine crashes?** Flink restores the last checkpoint (state + Kafka
   offsets) and replays from there. Because duplicates are ignored and each Redis write is a full
   snapshot, the final result is the same. We tested it by killing the TaskManager.

6. **How does state not grow forever?** Each session has an event-time timer 30 minutes after its
   last event; when the watermark passes it, the state is deleted. The state itself is capped
   (20 events, 100 ids).

7. **How is the recommendation computed?** Candidates come from Redis: ALS (`cand:user`), co-view
   lists of the 5 most recent items, and `popular`. Each signal is scaled to 0..1 and combined
   with the weights in `config/model.yml` (0.35, 0.35, 0.20, 0.10). Purchased and viewed items are
   removed; the top 10 are written. `session_similarity` is still 0 (open question Q3).

8. **What limits throughput, and what is the delay?** Python code per event plus one Redis round
   trip. With 2 parallel tasks: about 0.3 s average delay at 100 events/s, but at 1,000 events/s
   the job falls behind (2.4 s average and rising). With 4 tasks (one per Kafka partition):
   0.6 s at 1,000 events/s.
