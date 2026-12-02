# Feed Fan-Out

A backend-only feed fan-out system in the style of Twitter or Instagram:
users follow each other, post short text, read a personal feed of the people
they follow, and search all posts. There is no UI; the API is documented with
Swagger.

Storing a post is easy. The hard part is getting it into every follower's
feed without making the write slow, without double-delivering it, and without
one account with a huge following turning a single post into millions of
writes. This project is built around those problems:

- Posts are accepted synchronously and propagated asynchronously through
  Kafka.
- Accounts above a follower threshold (the "celebrity problem") skip
  per-follower fan-out; their posts are merged into readers' feeds at read
  time instead.
- Consumers are idempotent, retry with backoff, and dead-letter what they
  can't process, and a lag monitor warns when a consumer falls behind.

**Stack:** NestJS (TypeScript), PostgreSQL with Prisma, Kafka (kafkajs),
Redis (ioredis), Elasticsearch.

## Architecture

```mermaid
flowchart LR
    client["Client"]

    subgraph api["NestJS app"]
        postsApi["POST /posts<br/>rate limited per author"]
        feedApi["GET /feed"]
        searchApi["GET /search"]
        fanout["Fan-out consumer<br/>group feed-fanout-consumer"]
        indexer["Search indexer<br/>group search-indexer-consumer"]
    end

    pg[("PostgreSQL<br/>users, follows, posts")]
    redis[("Redis<br/>feeds, celebrity posts,<br/>rate limits, idempotency keys")]
    es[("Elasticsearch<br/>posts index")]

    subgraph kafka["Kafka"]
        topic[["post.created"]]
        dlqFeed[["post.created.dlq"]]
        dlqSearch[["post.created.search.dlq"]]
    end

    client --> postsApi
    postsApi -->|"1. insert post"| pg
    postsApi -->|"2. publish event"| topic
    postsApi -.->|"rate-limit counter"| redis

    topic --> fanout
    topic --> indexer
    fanout -->|"author and followers"| pg
    fanout -->|"ZADD per follower, or to the<br/>author's celebrity set"| redis
    fanout -.->|"after 3 failed retries"| dlqFeed
    indexer -->|"post content"| pg
    indexer -->|"index document"| es
    indexer -.->|"after 3 failed retries"| dlqSearch

    client --> feedApi
    feedApi -->|"feed + followed celebrities' posts"| redis
    feedApi -->|"hydrate posts"| pg

    client --> searchApi
    searchApi -->|"match query"| es
```

**Write path.** `POST /posts` first passes the per-author rate limiter
(a counter in Redis). The post is then written to PostgreSQL, the source of
truth, and a `post.created` event (`postId`, `authorId`, `createdAt`) is
published to Kafka. The response returns once both are done; fan-out and
indexing happen later. `POST /users` and `POST /follows` write only to
PostgreSQL. Every follow increments the followed user's denormalized
`followerCount` in the same transaction.

**Two consumers.** Two consumer groups read `post.created` independently.

- The fan-out consumer looks up the author and their followers in
  PostgreSQL and adds the post id to each follower's Redis sorted set
  `feed:{userId}`, scored by the post's timestamp. If the author is at or
  above the celebrity threshold, it instead adds the post once to
  `celebrity_posts:{authorId}`.
- The search indexer reads the post from PostgreSQL and indexes it into the
  Elasticsearch `posts` index under its `postId`.
- Both consumers mark each processed post with an idempotency key in Redis.
  A message that still fails after three retries goes to that consumer's
  own dead-letter topic.

**Read paths.** `GET /feed` reads the user's sorted set newest-first,
merges in recent posts from any celebrity accounts the user follows, and
hydrates the post ids from PostgreSQL. `GET /search` sends a full-text match
query to Elasticsearch and returns hits in relevance order.

## Key design decisions

### Fan-out on write, with fan-out on read above a follower threshold

Writing each post id into every follower's feed (fan-out on write) makes
feed reads a single sorted-set range query. It also makes one post from an
account with a million followers cost a million writes. So the fan-out
consumer checks the author's `followerCount` against
`CELEBRITY_FOLLOWER_THRESHOLD` (10000 in `.env.example`):

- **Below the threshold:** one `ZADD` per follower, into `feed:{followerId}`.
- **At or above it:** one `ZADD` into `celebrity_posts:{authorId}`, and no
  per-follower writes.

`GET /feed` finds which of the user's followees are celebrities with a
single query on the denormalized `followerCount`. If there are none, it
reads the requested page straight from `feed:{userId}`. Otherwise it reads
the top `offset + limit` entries from the user's own feed and from each
followed celebrity's set, merges them by timestamp, removes duplicates, and
then applies `offset`/`limit` to the merged list. The cost of this read
grows with `offset` and with the number of celebrities a user follows.
That's the trade for keeping a celebrity post to a single write.

### Kafka for decoupling, failing open when publishing fails

Post creation never waits for fan-out. The post is committed to PostgreSQL
first. Publishing `post.created` is a separate step: if it fails, the error
is logged with the post id and the request still returns 201. The post is
never rolled back. The producer is idempotent and uses `acks: all`. Its
retries are kept to a minimum: the producer's Kafka client uses
`retries: 0` and the producer itself `retries: 1`, the lowest kafkajs
allows for an idempotent producer. As a result, a Kafka outage makes the
publish fail in milliseconds instead of stalling `POST /posts` for tens of
seconds. The consumers use a separate Kafka client with kafkajs's default
retry, so a broker outage doesn't send them into a rapid restart loop.

The cost of failing open is that such a post is stored but never fanned out
or indexed (see [Known limitations](#known-limitations)).

### Two independent consumer groups

Fan-out (`feed-fanout-consumer`) and search indexing
(`search-indexer-consumer`) each have their own consumer group, so each
tracks its own offsets. Elasticsearch being slow or down holds back only
the indexer. Fan-out to Redis keeps up, and the reverse holds too. Each
group also has its own dead-letter topic and its own idempotency keys.

### Idempotency keys, retries and dead-letter topics shared by both consumers

Both consumers process messages through one shared handler in the `kafka`
module (`ResilientProcessor`):

1. **Parse.** A message that is not valid JSON, or has no `postId`, cannot
   be fixed by retrying, so it goes straight to the dead-letter topic with
   `retryCount: 0`.
2. **Skip duplicates.** If `processed:{consumerName}:{postId}` exists in
   Redis, the message was already handled and is skipped. Kafka delivers
   at least once, so redelivery is expected. If Redis can't be reached for
   this check, the message is processed anyway; the writes themselves are
   safe to repeat (`ZADD` of the same member, an Elasticsearch document
   overwritten under the same id).
3. **Process with retries.** Up to 4 attempts, with 500 ms, 1 s and 2 s of
   backoff between them, sending a consumer-group heartbeat after each
   wait.
4. **On success,** set the idempotency key with a 24-hour TTL.
5. **After the last retry fails,** publish a record to the consumer's DLQ
   (`post.created.dlq` or `post.created.search.dlq`). The record contains
   `originalPayload`, `errorMessage`, `failedAt`, `retryCount`,
   `consumerName`, `sourceTopic`, `sourcePartition` and `sourceOffset`. No
   idempotency key is set, so a replay is processed normally. If the DLQ
   publish itself fails, the offset is not committed and Kafka redelivers
   the message, so nothing is lost silently.

Replay is manual: republish a DLQ record's `originalPayload` to
`post.created`.

### Sequential message processing with a bounded write pool

Each consumer handles a batch of messages one at a time, in partition
order:

- After each message, its offset is marked as processed and a heartbeat is
  sent.
- Offsets are committed when the batch ends. Messages processed before a
  failure or rebalance keep their progress; only a hard crash mid-batch
  redelivers already-processed messages, which the idempotency keys then
  skip.
- Within one message, the fan-out consumer runs its per-follower `ZADD`s
  through a small worker pool capped at `FEED_FANOUT_CONCURRENCY` (10 in
  `.env.example`). A post to many followers therefore never opens
  unbounded concurrent Redis writes. Every write is attempted; if any fail,
  the whole message is retried, which is safe because re-adding a
  sorted-set member changes nothing.
- The search indexer makes one Elasticsearch call per message.
  `SEARCH_INDEXER_CONCURRENCY` is read and validated, but has no effect
  today.

A lag monitor checks both groups 10 s after startup and then every 30 s.
Lag is the topic's high watermark minus the group's committed offset. When
it exceeds `CONSUMER_LAG_WARNING_THRESHOLD` (100 in `.env.example`), the
monitor logs a warning.

### Fixed-window rate limiting with an atomic increment-and-expire

`POST /posts` is limited per author: at most `RATE_LIMIT_POSTS_MAX` posts
per `RATE_LIMIT_POSTS_WINDOW_SECONDS` (5 per 60 s in `.env.example`).

- **Counter:** the key `ratelimit:posts:{authorId}` is incremented by a
  small Lua script. On the first increment of a window, the same script
  also sets the key's expiry. Redis runs a script atomically, so a key can
  never be left without a TTL, which would lock the author out for good.
- **Over the limit:** the request gets a 429 whose message states the limit
  and how many seconds are left in the window.
- **Redis unavailable:** the limiter fails open. The request goes through
  and a warning is logged, since the limiter protects fan-out load and must
  not block posting.
- **Validation order:** the guard runs before request validation. A
  well-formed but unknown `authorId` therefore still counts against that
  id's limit before the request returns 404.

A fixed window is the simplest correct counter. Its known cost is listed
under [Known limitations](#known-limitations).

### Startup resilience: no infrastructure dependency blocks boot

The app boots and serves requests even if Redis, Kafka or Elasticsearch is
down:

- **Redis, Kafka and Elasticsearch** each connect in the background and
  keep retrying, logging failures and the eventual successful (re)connection.
- **PostgreSQL** is different: it's the source of truth. Its connection
  pool connects lazily on first query, so it doesn't block boot either, but
  requests that need it fail with a deliberate 503
  (`Database is temporarily unavailable`) while it's down.

Each request fails fast and clearly when a dependency it needs is down:

- `GET /feed` returns 500 within milliseconds when Redis is down. Commands
  are not queued while disconnected.
- `GET /search` returns 500 when Elasticsearch is down. Requests time out
  after 5 s, with no client retries.
- `POST /posts` still returns 201 when Kafka or Redis is down, through the
  publish and rate-limit fail-open paths above.

## Running it locally

### Prerequisites

- Node.js 22.12 or newer, and npm
- Docker with Docker Compose v2
- Free local ports 3000 (the app), 5432, 9092, 6379 and 9200

### Steps

```bash
# 1. Install dependencies
npm install

# 2. Create your local environment file
cp .env.example .env

# 3. Start PostgreSQL, Kafka, Redis and Elasticsearch
docker compose up -d

# 4. Generate the Prisma client (written to src/generated/, which is gitignored)
npx prisma generate

# 5. Apply the database migrations
npx prisma migrate deploy

# 6. Start the app in watch mode
npm run start:dev
```

Notes on the steps:

- Step 2 must come before step 3: `docker-compose.yml` reads the Postgres
  and Kafka settings from `.env`.
- `.env.example` holds only local Docker values, such as the Postgres
  username and password used by the local container. They aren't real
  secrets, which is why the file is committed and can be used as-is.
- Elasticsearch and Kafka take up to a minute to become ready after
  `docker compose up -d`. The app doesn't need to wait for them: it starts
  immediately and logs `Connected to Kafka` / `Connected to Elasticsearch`
  once they're reachable.
- Kafka topics (`post.created` and the two DLQ topics) are created
  automatically by the broker on first use, with one partition each.

The API listens on `http://localhost:3000`, and the Swagger UI is at
**http://localhost:3000/docs**. It documents every endpoint's request and
response shapes and its real error responses, and you can call the API from
it. The raw OpenAPI document is at `/docs-json`.

### Try it

```bash
# Create two users (note the ids in the responses)
curl -s -X POST localhost:3000/users -H 'content-type: application/json' -d '{"username":"alice"}'
curl -s -X POST localhost:3000/users -H 'content-type: application/json' -d '{"username":"bob"}'

# Alice follows Bob
curl -s -X POST localhost:3000/follows -H 'content-type: application/json' \
  -d '{"followerId":"<alice-id>","followingId":"<bob-id>"}'

# Bob posts
curl -s -X POST localhost:3000/posts -H 'content-type: application/json' \
  -d '{"authorId":"<bob-id>","content":"Hello from the fan-out pipeline"}'

# A moment later: Alice's feed, and a search
curl -s "localhost:3000/feed?userId=<alice-id>"
curl -s "localhost:3000/search?q=pipeline"
```

## Testing

**Unit tests:**

```bash
npm test
```

- Tested in isolation, with mocked PostgreSQL, Kafka, Redis and
  Elasticsearch clients:
  - the business services and both Kafka consumers
  - the shared retry/DLQ handler and the lag monitor
  - the rate-limit guard and the Postgres error filter
  - the Redis, Kafka and Elasticsearch wrappers
- No running services are needed.
- Tests live next to the file they test (`*.spec.ts`).

**End-to-end smoke tests:**

```bash
npm run test:e2e
```

- **Requirements:** the Docker stack running (`docker compose up -d`),
  migrations applied, and a `.env` file.
- **What they do:** boot the real application in-process and drive it over
  HTTP through the main flows:
  - one user follows another, and the follower count updates
  - a post appears in the follower's feed
  - the post is found by search
  - going over the rate limit returns 429 and creates no post
- **Repeatable:** each run uses fresh usernames and content, so no
  database reset is needed. The feed and search steps poll for up to 10
  seconds rather than sleeping a fixed time. The rate-limit test sets a low
  limit through environment variables in the test setup.
- **Stop any running dev server first**, so only one app instance consumes
  `post.created`. Otherwise this run's posts may be fanned out and indexed
  by the other process instead.
- **Known flakiness:** the feed step depends on the test app's Kafka
  consumers joining their groups within the 10-second poll. When nothing
  else is in the groups, joining takes about 3 seconds.
  - **A normal stop is fine.** Stopping the dev server with Ctrl+C (or
    SIGTERM) runs the app's shutdown hooks, so its consumers leave their
    groups immediately. The suite also closes its own app cleanly, so
    back-to-back E2E runs are unaffected.
  - **An unclean kill isn't.** After `kill -9` or a crash, the old
    consumers stay in their groups until the broker's 30-second session
    timeout expires, and the feed step can time out in the meantime. Wait
    about 30 seconds before running `npm run test:e2e`, or run it again if
    the feed step times out.

## Known limitations

These are deliberate scope decisions for this build, not oversights.

- **A failed Kafka publish is logged, not retried.** The post is stored in
  PostgreSQL but never reaches followers' feeds or the search index. A
  transactional outbox (writing the event in the same database transaction
  and relaying it to Kafka) would close this gap.
- **A long Redis outage sends fan-out messages to the DLQ.** Each fan-out
  message exhausts its retries within a few seconds and is dead-lettered,
  so posts made during the outage need a manual replay from
  `post.created.dlq` once Redis is back. The same applies to the search
  indexer and `post.created.search.dlq` during an Elasticsearch outage.
- **Consumer lag can read 0 while messages are being dead-lettered.** Lag
  measures whether a consumer keeps up, not whether it succeeds: a consumer
  can drain its backlog straight into the DLQ. Growth of the DLQ topics is
  the real failure signal; there is no alerting on it.
- **Fixed-window rate limiting allows up to 2x the limit across a window
  boundary.** An author can post the full limit at the end of one window
  and again at the start of the next.
- **Other scope limits:**
  - no authentication; `authorId` and `userId` are taken from the request
  - no unfollow
  - offset pagination, not cursor pagination
  - a single global celebrity threshold
  - single-partition topics, so each consumer group processes messages one
    at a time

## Future scope

Intentionally not part of this build:

- WebSocket push for real-time feed updates
- Cursor-based pagination on feed reads
- A basic metrics/observability dashboard
- Unfollow
- Authentication
- A transactional outbox for the post write and the Kafka publish

## Development approach

This project was built spec-first:

- Durable decisions are written down before any code:
  [architecture](context/architecture-context.md),
  [code standards](context/code-standards.md) and
  [scope](context/project-overview.md).
- Each unit of work has a numbered feature spec in
  [`context/feature-spec/`](context/feature-spec/) that locks its scope.
- Code was written against those specs and reviewed against them.
- [`context/progress-tracker.md`](context/progress-tracker.md) records what
  was built for each spec, every deviation from a spec and why, and how
  each part was verified.

Start there for the reasoning behind any part of the code.
