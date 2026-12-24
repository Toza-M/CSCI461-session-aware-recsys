# Serving and evaluation study notes (Member 4)

Plain-English notes on the ideas behind `api/`, `dashboard/`, `evaluation/` and the system tests.
How to run things: [serving-guide.md](serving-guide.md). Open points: [serving-questions.md](serving-questions.md).

## 1. What FastAPI does

FastAPI is a Python web framework. You write normal functions and put a decorator on them:

```python
@app.get("/recommendations/{session_id}")
def recommendations(session_id: str = Path(..., pattern=...), k: int = Query(10, ge=1, le=100), ...):
```

- FastAPI reads the URL, takes `session_id` from the path and `k` from `?k=...`, **converts and
  checks** them (`ge=1, le=100` means 1 to 100, `pattern` is a regular expression), and only then
  calls the function. A bad value never reaches our code: FastAPI answers **422** with a clear
  message.
- The function returns a Python dict; FastAPI turns it into JSON.
- `uvicorn` is the web server that runs the app (in the `api` container on port 8000).
- **Exception handlers** turn errors into clean answers: any Redis error becomes **503**
  ("redis unavailable"), any other error **500** `{"detail": "internal error"}`; the stack
  trace goes to the log, never to the user.
- **Middleware** runs around every request: ours logs the method, path, status and time in ms.
- **Dependencies** (`Depends(get_redis)`) hand the Redis client to the function. The tests replace
  `get_redis` with a fake in-memory Redis (fakeredis), so they run without Docker.

## 2. What a Redis connection pool does

Opening a TCP connection to Redis for every request costs time. A **connection pool** keeps a
few connections open: a request borrows one, uses it and gives it back. It is created **once at
startup** (the `lifespan` function) and shared by all requests. Every call has a **timeout**
(0.5 s): if Redis hangs, the API answers 503 quickly instead of hanging too.

## 3. Why the API falls back to `popular`

`rec:session:{id}` exists only after the stream job has seen the session, and it expires after
30 minutes without events (TTL). A brand-new visitor, a session id from yesterday or a typo would
otherwise get an empty page. So the API returns the overall most popular products with
`"source": "popular"`, and sets the snapshot fields to `null`: the caller can always see whether
the list is personal or generic. The answer is still **200**: "no personal list yet" is not an
error.

## 4. What next-item evaluation means

The real product question is: *while someone is browsing, do we show them what they will click
next?* So the offline test copies that:

1. Take a session from the **test** days, for example views of A, B, C, D.
2. After A, ask every method for 10 items using only A. Is B among them?
3. After A B: is C among them? After A B C: is D among them?
4. **HitRate@10** = share of these steps where the next product was in the top 10.
   **NDCG@10** also rewards putting it near the top (position 1 counts 1, position 2 0.63, ...).
   **Coverage** = how many different products a method recommends at all.

`all` counts every next product. `new` counts only steps where the next product was not seen
earlier in the session: re-views are easy to "predict" by repeating the session, `new` measures
discovery.

The hybrid is evaluated with **the same code** as production (`flink/jobs/recsys_logic.py`), and
the metrics with Member 2's functions (`spark/jobs/batch/metrics.py`), so nothing is re-implemented.

## 5. Why the split is by time, and what leakage would look like

The system is used on the future. If the candidates (popularity, co-view, ALS) were built with
data that includes the test days, they would already "know" which products are hot on those days,
and every method using them would look better than it is: **leakage**. In my results it would look
like: popularity suddenly very strong on test days, co-view lists containing pairs that only
occur in test sessions, or `popular` scores that match a count including the test days.

The evaluation therefore **checks** before scoring anything:

- the ALS model's `train_to` is before the test start,
- every `popular` score equals the popularity computed from training days only, and does
  **not** equal the one including test days,
- 50 random `cand:item` lists match the co-view counts from training sessions only, and no
  product seen only on test days has a list,
- every evaluated event is inside the test period.

(This check found the real problem at first: the gold tables included the sample test days; they
were rebuilt with `--train-to 2019-10-28`.)

## 6. How delay and throughput are measured, and what saturation means

- **Delay** of one update = `written_at - last_sent_at`: from the replayer handing the newest
  event to Kafka until Flink wrote the new recommendation to Redis (contract section 5). Both
  times are written into the data itself, so nothing is guessed. We report average, p50 (median),
  p95, p99 and max: the tail (p99) matters, because users notice the slow cases.
- **Throughput** = events / (first send until the last snapshot is written). The replayer's
  achieved send rate is reported next to it, plus Flink's own peak "records in per second".
- **Saturation**: if events arrive faster than the job can score them, a queue builds up. Delay
  then grows with every event, and when the replayer stops, the job still needs seconds to finish
  the queue (the **catch-up time**). The lowest rate where catch-up is more than 2 s is the
  saturation point **of this laptop with this setup** (parallelism 2, Docker Desktop), not a
  general limit of Flink.
- Kafka's consumer lag stays 0 here, because Flink pulls messages into its own buffers
  immediately; the queue is inside Flink. So catch-up time is the honest signal.

## 7. Why the median of 3 runs

A laptop does many other things (Windows updates, the browser, Docker itself). One run can be
slowed down by chance. Running every rate 3 times and reporting the **median** (the middle value)
means one unlucky run does not decide the result; the median ignores one outlier in either
direction. Every single run is also saved (`delay_throughput_runs.csv`), so the spread is visible.

## 8. Likely TA questions

1. **Why does the API return 200 for an unknown session?** Because it still returns useful
   recommendations (popular items) and says so with `"source": "popular"`. 404 would force every
   client to handle an error for a normal situation (new visitor).
2. **What happens when Redis is down?** Every endpoint answers 503 "redis unavailable" within the
   timeout; nothing crashes, and the API recovers by itself when Redis is back (tested).
3. **Why a connection pool?** Reusing open connections avoids a TCP connect per request; one pool
   per process, created at startup.
4. **What exactly is "delay"?** `written_at - last_sent_at` per snapshot: Kafka + Flink + candidate
   lookup + scoring + Redis write. The API read is not included (measured separately by the load
   test).
5. **How did you avoid leakage in the model comparison?** Time split; candidates rebuilt from
   training days only; four guards asserted in code before any scoring (section 5).
6. **Is the session-aware hybrid better?** Session-based methods beat popularity and ALS-only by a
   wide margin. But the production hybrid is slightly below co-view of the last item; the ablation
   shows why (viewed-item filter, popularity and ALS weights). Answer with the real table in
   `evaluation/README.md`.
7. **What is your saturation point and is it a general result?** Between 500 and 1000 events/s on
   this laptop: at 500/s the job keeps up (p50 391 ms, catch-up 0.3 s), at 1000/s all 3 runs fall
   behind (catch-up 6 s, p50 4.2 s); it processes at most about 830-1,030 events/s. It is not
   general: it depends on the machine, Docker, parallelism 2 and the Python scoring step
   (Member 3 measured that parallelism 4 keeps up at 1000/s).
8. **Why median of 3 runs and why p99?** Median removes one noisy run; p99 shows the slow tail that
   averages hide.
