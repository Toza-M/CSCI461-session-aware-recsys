# Streaming methodology (draft, Member 3)

*Draft for the paper. Numbers are from single runs on one laptop (Docker Desktop) with TEST
candidates built from the October sample, not the final ALS model.*

## Pipeline

A replayer sends the REES46 events to a Kafka topic with four partitions, keyed by session, so
all events of a session stay in order. A PyFlink 1.20 job reads the topic through a Flink SQL
table that defines event time from the event's original timestamp (`event_ts`) and a watermark
five seconds behind the newest event, computed separately for each partition. After parsing,
each message is validated with the same cleaning rules as the batch silver table; invalid
messages go to a side output, where they are logged and counted, and the job continues.

## Session state

Events are keyed by session. For each session the job keeps a small state object in Flink's
keyed state: the last 20 events, the last 100 event identifiers, and the purchased items. A
session ends after 30 minutes without events, measured in event time, so the result does not
depend on the replay speed. Whether an event continues a session, starts a new one, or belongs
to a session that is already over is decided only from event times. An event-time timer deletes
the state 30 minutes after the last event, which bounds memory. Repeated event identifiers are
ignored, so a resent event does not change the result.

## Recommendation

For every accepted event, the job reads its candidates from Redis in one round trip: the user's
ALS candidates, the co-view lists of the five most recent items in the session (weighted by event
type and by recency), and the global popularity list. Each signal is scaled to [0, 1] within the
candidate list and combined with the weights in the shared configuration file (0.35 ALS, 0.35
session similarity, 0.20 co-view, 0.10 popularity). Session similarity is not yet defined and is
currently zero. Items already purchased or viewed in the session are removed, and the ten best
items are written to Redis as one JSON snapshot with a single `SET` and a 30-minute expiry. Each
snapshot contains the time the newest event was sent (`last_sent_at`) and the time it was written
(`written_at`); their difference is the end-to-end delay.

## Fault tolerance

The job takes a checkpoint every 30 seconds, containing the session state and the Kafka offsets,
and restarts with a fixed delay after a failure. Because each Redis write is a complete snapshot
that depends only on the session's events and the candidates, writing it again gives the same
value, so reprocessing after a restart does not change the result.

## Evaluation of the streaming layer

We replayed 1,852 events (438 sessions) and a 20,000-event slice of the test week (4,718
sessions). Every session received a snapshot, every snapshot matched the contract schema, and no
purchased item was recommended back. Replaying the same 12,000 events twice at the same time
gave 12,000 detected duplicates and snapshots identical to a single replay. Killing the
TaskManager during a replay caused a restore from the last checkpoint, and all 2,764 final
snapshots were identical to an uninterrupted run.

| Input rate | Parallelism | Mean delay | p95 | Max |
|---|---|---|---|---|
| 100 events/s | 2 | 294 ms | 380 ms | 447 ms |
| 1,000 events/s | 2 | 2,351 ms | 3,901 ms | 4,681 ms |
| 1,000 events/s | 4 | 630 ms | 1,214 ms | 1,799 ms |

At 100 events/s the delay stays below half a second. At 1,000 events/s two parallel tasks cannot
keep up and the delay grows during the run; four tasks, one per Kafka partition, keep the mean
delay near 0.6 s. Two settings mattered most: PyFlink's default buffering (bundles of up to one
second) raised the delay at 100 events/s to about 7 s, and a watermark computed after the Kafka
source, instead of per partition inside it, wrongly marked 38 of 30,000 events as late under
load.
