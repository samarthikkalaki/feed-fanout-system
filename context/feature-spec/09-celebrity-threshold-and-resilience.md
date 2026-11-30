# Feature Spec 09 — Celebrity Threshold & Resilience

## Goal

Complete the three mandatory non-tutorial additions: fan-out-on-write vs.
fan-out-on-read switching at a follower-count threshold, a dead-letter/
retry path with idempotency keys, and consumer lag/backpressure handling,
applied to **both** Kafka consumers (`feed-fanout-consumer` from spec 05,
`search-indexer-consumer` from spec 07), since both consume the same
`post.created` event and share the same failure modes. Also closes the
known rate-limiter limitation carried over from spec 08.

Parts are implemented, verified and committed separately, in order:

1. Celebrity threshold + read-time merge
2. Shared resilience handler (idempotency, retry, DLQ)
3. Backpressure (eachBatch, concurrency cap, lag monitoring)
4. Atomic rate-limiter window

---

## Part 1 — Celebrity threshold (fan-out-on-write vs. fan-out-on-read)

### Mechanism

- Config: `CELEBRITY_FOLLOWER_THRESHOLD` (env var, e.g. `10000`).
- When `feed-fanout-consumer` processes a `post.created` event, it checks
  the author's `User.followerCount` (denormalized, kept accurate by the
  `follows` module since spec 02).
- **Below threshold:** fan-out proceeds exactly as spec 05 — write to every
  follower's `feed:{followerId}` sorted set.
- **At or above threshold:** per-follower fan-out is skipped entirely.
  The post is written once to `celebrity_posts:{authorId}` (score =
  timestamp). This avoids writing to potentially millions of follower
  sorted sets for one post.
- The threshold check and the `celebrity_posts:{authorId}` key format are
  shared by the fan-out consumer and the feed read, so both always agree
  on who counts as a celebrity.

### Read-time merge (`GET /feed`, extending spec 06)

1. Find which accounts the reader follows are at or above the threshold
   (via `FollowsService.getFollowingIds(userId)` and `UsersService`).
2. If none: read the feed exactly as spec 06 does.
3. If some: read the top `offset + limit` entries (with scores) from the
   reader's `feed:{userId}` and from each celebrity's
   `celebrity_posts:{authorId}`.
4. Merge newest first by timestamp, remove duplicate post IDs, then cut
   out the requested `offset`/`limit` page.
5. Hydrate post IDs via `PostsService`, preserving merged order.

Reading `offset + limit` per source (rather than a fixed small number) is
required for paging to stay correct past the first page. The read cost
grows with `offset`, which is accepted at MVP scale; cursor-based
pagination remains future scope.

This mirrors the standard "Design Twitter" answer: fan-out-on-write for
normal users (cheap reads, since the work happened at write time),
fan-out-on-read for celebrities (cheap writes; the read side pays a small,
bounded merge cost instead).

### Out of scope

- Any UI/flagging of "celebrity" status — purely a backend optimization,
  invisible in the API response shape
- A per-user configurable threshold — one global threshold for MVP

---

## Part 2 — Dead-letter queue, retry, and idempotency (shared across both consumers)

### Shared handler

A reusable wrapper lives in the `kafka` infrastructure module —
`processWithResilience(message, handlerFn, consumerName)` — used by both
`feed-fanout-consumer` and `search-indexer-consumer`, so retry/DLQ/
idempotency logic is written once, not duplicated per consumer.

### Idempotency key

- Redis key: `processed:{consumerName}:{postId}` (e.g.
  `processed:feed-fanout:abc123`), TTL 24 hours — long enough to cover
  realistic redelivery windows, not kept forever.
- Before processing, the handler checks
  `GET processed:{consumerName}:{postId}`. If present, the message is
  skipped (already successfully processed), logged as skipped, and the
  offset is committed without reprocessing.
- The key is set only **after** processing succeeds — never before. So a
  message that exhausts its retries and lands in the DLQ leaves no key
  behind, and a later manual replay (republished to the original topic)
  is processed normally through this same check. No DLQ-specific
  idempotency handling is needed.
- This is a two-step check-then-set rather than an atomic
  set-if-not-exists. That is safe here because the topic has a single
  partition (only one consumer in a group ever owns it) and messages are
  processed one at a time (Part 3), so two copies of the same message are
  never processed concurrently.
- If Redis is unreachable during the check, the handler fails open:
  it processes the message anyway and logs a warning. The underlying
  writes are already idempotent (sorted-set members, Elasticsearch doc ID
  = `postId`), so the worst case is redundant work, not duplicate data.
- Cost: two Redis operations per message — negligible next to the actual
  work, and Redis is already in the write path.

### Retry

- On a processing error, retry in-process up to 3 times with exponential
  backoff (500ms, 1s, 2s) before giving up on that message.

### Dead-letter queue

- If all retries fail, the message is published to a DLQ topic —
  `post.created.dlq` for fan-out, `post.created.search.dlq` for search
  (separate topics, since the two failures are different problems with
  potentially different fixes) — with the original payload plus error
  context (error message, timestamp, retry count).
- DLQ publishing uses the producer-side Kafka client (the one with
  `retries: 0`), never the consumer's client, per the client separation
  in specs 04/05.
- After the DLQ publish succeeds, the original message's offset is
  committed — the consumer moves on rather than retrying the same message
  forever.
- If the DLQ publish itself fails, the offset is **not** committed, so
  the message is redelivered rather than lost.
- DLQ replay is a manual operational action (republish the DLQ payload to
  `post.created`) — not automated for MVP.

### Out of scope

- Automatic DLQ replay/reprocessing
- Alerting integration (e.g. paging on DLQ message count) — logging is the
  deliverable

---

## Part 3 — Consumer lag / backpressure handling

### Why `eachBatch`

Both consumers switch from `eachMessage` to `eachBatch`. This is not a
fetch-side performance optimization (the client fetches from the broker in
chunks either way) — it's about **visibility and control**. `eachBatch`
hands the handler the whole pending batch as one array, which matters most
when a consumer restarts and finds a large backlog: the backlog can be
drained deliberately rather than as an uncontrolled burst.

### Concurrency cap

- Messages within each `eachBatch` call are processed **one at a time, in
  order**. Parallelism is applied **inside** a single message: its writes
  (Redis `zAdd` per follower for fan-out) run through a bounded pool,
  e.g. 10 at a time (configurable per consumer via env var:
  `FEED_FANOUT_CONCURRENCY`, `SEARCH_INDEXER_CONCURRENCY`).
- This bounds load on Redis/Elasticsearch to roughly 10 writes in flight,
  regardless of whether a batch holds 3 messages or 300, or a post has 5
  followers or 5,000.
- Sequential message processing is deliberate: it keeps the Part 2
  idempotency check-then-set free of races, and keeps offset commits
  simple. The batch's offset is committed only after every message in it
  has been processed or routed to the DLQ.
- For the search consumer, each message is a single index call, so search
  indexing is effectively sequential within a batch.

### What this does and does not solve

- **Solves:** a large batch (e.g. after a restart finds a backlog) or a
  high-follower post never turns into an unbounded burst of simultaneous
  Redis/Elasticsearch writes.
- **Does not solve:** sustained lag. If messages arrive faster than the
  consumer can drain them, lag keeps growing — the cap makes processing
  safe, not faster. That is observed, not fixed (below).

### Lag monitoring

- Consumer lag (committed offset vs. the topic's latest offset) is checked
  periodically via the Kafka admin client, per consumer group.
- If lag exceeds `CONSUMER_LAG_WARNING_THRESHOLD`, a warning is logged
  with the current lag — a visible operational signal, not an automatic
  scaling action.

### Out of scope

- Auto-scaling consumer instances or partitions in response to lag
- A circuit breaker that pauses the consumer — the concurrency cap is the
  chosen mitigation

---

## Part 4 — Atomic rate-limiter window (carried over from spec 08)

### Problem

Spec 08's `RateLimitGuard` runs `INCR` and `EXPIRE` as two separate Redis
commands. If `EXPIRE` fails after the first `INCR` of a window, the key
never expires, and once the count passes the limit that user is locked
out of posting permanently. Spec 08 accepted this as a known limitation.

### Fix

- Replace the separate `INCR` + conditional `EXPIRE` with one atomic
  operation: a small Lua script (via `EVAL`) that increments the key and
  sets the expiry when the count is 1, in a single round trip.
- Expose it as one generic method on `RedisService` (e.g.
  `incrWithExpiry(key, windowSeconds)`) with no rate-limit logic of its
  own, per the infrastructure-module rule in code-standards.md.
- `RateLimitGuard` calls that method instead of `incr` + `expire`. The
  algorithm stays a fixed-window counter, and fail-open behavior is
  unchanged.
- Remove the `incr` and `expire` wrappers from `RedisService` if nothing
  else uses them after this change.

### Out of scope

- Changing the algorithm (sliding window, token bucket)
- Adding a `Retry-After` header

---

## Config additions (add to `.env.example`)

- `CELEBRITY_FOLLOWER_THRESHOLD`
- `CONSUMER_LAG_WARNING_THRESHOLD`
- `FEED_FANOUT_CONCURRENCY`
- `SEARCH_INDEXER_CONCURRENCY`

## Documentation updates (at the end of this spec)

Update `architecture-context.md` once, after all four parts are done:

- Redis key structure: `feed:{userId}`, `celebrity_posts:{authorId}`,
  `ratelimit:posts:{authorId}`, `processed:{consumerName}:{postId}`
- Kafka topics: `post.created.dlq`, `post.created.search.dlq`

## Acceptance criteria

**Part 1**

- A post from an author at or above the threshold appears in
  `celebrity_posts:{authorId}` and in no follower's `feed:{userId}`
- `GET /feed` for a user following a celebrity returns that celebrity's
  posts merged in, ordered by timestamp alongside normal posts, and paging
  stays correct past the first page

**Part 2**

- Redelivering an already-processed message (same `postId`, same
  consumer) is skipped via the idempotency key, with a log line saying so
- A message that fails processing 3 times lands in the matching DLQ
  topic, no idempotency key is set for it, and the consumer keeps
  processing later messages
- Manually replaying a DLQ message to `post.created` processes it
  normally, with no special handling

**Part 3**

- A large batch (e.g. a backlog after a consumer restart) never exceeds
  the configured concurrency cap in simultaneous Redis/Elasticsearch
  writes
- Consumer lag above the configured threshold produces a visible warning

**Part 4**

- `RateLimitGuard` uses a single atomic increment-with-expiry call; a key
  created by the guard always has a TTL, verifiable via
  `TTL ratelimit:posts:{authorId}` in redis-cli right after a first post

## Current status / next step

Part 1 implemented and verified. Next: Part 2 (shared resilience handler).
