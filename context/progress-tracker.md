# Progress Tracker — Feed Fan-Out Backend System

This file is updated after each feature spec is implemented and reviewed —
not before, and not mid-implementation. It's the single source of truth for
what's actually done vs. what's planned.

## How to log an entry

Each completed feature spec gets one entry:

### [NN] - feature-name

- **Status:** Done
- **What was built:** one or two lines, plain description
- **Deviations from spec:** any deviation that was flagged and approved
  during implementation (per ai-workflow-rules.md), or "None"
- **Notes:** anything worth remembering later (e.g. a tradeoff made, a
  follow-up item spun off into future scope)

## Status legend

- **Not started** — spec not yet written or not yet picked up
- **Spec drafted** — spec written, not yet locked
- **Spec locked** — spec locked, implementation not yet started
- **In progress** — implementation underway
- **Done** — implemented and reviewed against its spec
- **Blocked** — waiting on a decision or a dependency

## MVP progress

### 01 - setup

- **Status:** Done
- **What was built:** NestJS project scaffold; docker-compose.yml running
  Postgres, Kafka (KRaft, single broker), Redis, and Elasticsearch; all 10
  module skeletons (users, follows, posts, feed, search, common, prisma,
  kafka, redis, elasticsearch) registered in app.module.ts; @nestjs/config
  wired globally with .env.example; kafka/redis/elasticsearch infra modules
  each connect on startup and log a health-check line (kafkajs producer
  connect, ioredis `.connect()`, `client.ping()` respectively); Prisma set
  up against the local Postgres container (schema.prisma + prisma.config.ts,
  `@prisma/adapter-pg` driver adapter, PrismaService wrapping PrismaClient
  with connect/disconnect lifecycle), verified via `prisma validate`,
  `prisma generate`, and `prisma db push`, informed by the installed
  `prisma-cli`/`prisma-database-setup`/`prisma-client-api` skills. Verified
  end-to-end: full docker-compose stack + `npm run start` booted cleanly
  with all 5 connections (Postgres/Kafka/Redis/Elasticsearch + app) logging
  success, then torn down.
- **Deviations from spec:** Pinned `prisma`/`@prisma/client` to `7.10.0`
  explicitly rather than installing `latest` — `prisma@latest` currently
  resolves to an `8.0.0` release candidate while `@prisma/client@latest` is
  still `7.10.0`; installing unpinned would have mismatched majors.
  Generated Prisma Client output path set to `src/generated/prisma` (not
  the skill's default `../generated`, which lands outside `src/`) so it's
  inside `tsconfig.build.json`'s `rootDir`/`include` scope and actually gets
  compiled. Both flagged and applied without further approval needed as
  straightforward implementation-detail fixes, not scope changes.
- **Notes:** Prisma integration went through Prisma's official skills
  package instead of the originally-planned MCP server (already reflected
  in this spec's own revision history) — Prisma's current MCP server is
  remote-only and scoped to Prisma Postgres, not applicable to our
  self-hosted container. During implementation the agent mistakenly ran
  `cp .env.example .env` once (a write to `.env`, forbidden under
  ai-workflow-rules.md even though spec wording seemed to call for it) —
  caught and flagged immediately, not repeated; all subsequent verification
  used inline shell env vars instead of touching `.env`.

  **Post-review fix (structural):** the human found `ElasticsearchService`
  had the same cold-start bootstrap-blocking bug already fixed for Redis
  (spec 05) and Kafka (spec 04): `onModuleInit` did `await
this.client.ping()` before resolving, so Elasticsearch being unreachable
  at startup blocked/crashed Nest's bootstrap, breaking unrelated paths
  like `POST /posts`/`GET /users`. Fixed the same way as Redis/Kafka:
  `onModuleInit` is no longer async and fires a background
  `pingWithRetry()` loop (5s between attempts, mirroring
  `KAFKA_RECONNECT_RETRY_DELAY_MS`) without being awaited, so bootstrap
  never blocks on it; `onModuleDestroy` (newly added — this service had
  none before) sets a `shuttingDown` flag to stop the loop cleanly and
  closes the client. One real difference from Redis/Kafka, noted rather
  than papered over: Elasticsearch's client is stateless HTTP per request,
  not a persistent connection like ioredis/kafkajs — so `index()`/
  `search()` calls need no reconnect logic of their own once the server is
  reachable again; the retry loop exists solely to keep the "still
  down"/"connected" log signal accurate without blocking boot. Added
  `elasticsearch.service.spec.ts` (6 tests, none existed before) covering
  the same shape of cases as the Redis/Kafka specs: no throw/block on
  startup failure, retry-until-connected then stop, success/error logging,
  stop-on-destroy, and index/search delegation — 50 tests passing across
  all spec files, `tsc --noEmit` clean. Verified live end-to-end: with the
  Elasticsearch container stopped, a fresh `npm run start` logged `Nest
application successfully started` well before Elasticsearch's own
  connection-error logs even began appearing, and `POST /users`, `GET
/users/:id`, `POST /posts` all worked normally (26ms for the post);
  starting the container afterward (no app restart) produced
  `[ElasticsearchService] Connected to Elasticsearch` with no further
  action needed.

- **Deviations from spec:** None — same reasoning as the Redis/Kafka
  fixes: spec 01's acceptance criteria ("Elasticsearch — `client.ping()`
  succeeds... logs a clear success line on boot") describes the happy-path
  definition of a successful connection, not a requirement that a failed
  one must block bootstrap.

### 02 - users-follows

- **Status:** Done — reviewed and closed
- **What was built:** `UsersModule` (`POST /users`, `GET /users/:id`) and
  `FollowsModule` (`POST /follows`, `GET /users/:id/followers` — implemented
  in `FollowsController` per spec) as separate NestJS modules, each importing
  `PrismaModule` directly with no cross-module service calls. Added `User`
  and `Follow` models to `schema.prisma` (composite PK on
  `(followerId, followingId)`) and ran the first real
  `prisma migrate dev` migration (`add_users_and_follows`) after resetting
  the local Postgres volume per the spec's pre-implementation note.
  `FollowsService.createFollow` validates self-follow and non-existent
  users up front, then inserts the `Follow` row and increments
  `followingId`'s `followerCount` in one `$transaction`, catching a
  Prisma `P2002` unique-constraint violation and translating it to
  `BadRequestException` for duplicates. `getFollowerIds`/`getFollowingIds`
  added for later specs (05, 09). Unit tests added for both services
  (`users.service.spec.ts`, `follows.service.spec.ts`) mocking
  `PrismaService`. Verified against the live stack: full user/follow flow,
  duplicate/self-follow/non-existent-user 4xx cases, and validation-error
  4xx all exercised manually via curl against a running instance.
  On review, `getFollowerIds`/`getFollowingIds` test coverage was found to
  only exercise the multi-result case; added empty-array cases for both
  methods plus a shared-follow-graph case (A follows B and C; verifies B
  and C each resolve to 1 follower/0 following, and A resolves to
  0 followers/2 following) to `follows.service.spec.ts` — now 16 tests
  passing across both spec files.
- **Deviations from spec:** None from the spec's own scope. One dependency
  addition flagged and approved before implementing: `class-validator` +
  `class-transformer` were not yet in `package.json`; installed them and
  added a global `ValidationPipe` (`whitelist: true, transform: true`) in
  `main.ts`, since `code-standards.md` already mandates DTO validation via
  `class-validator` and this is the first spec with DTOs. During review, a
  `GET /users` (`findAll`) endpoint was found on disk in
  `users.controller.ts`/`users.service.ts` that was never part of this
  spec's locked scope (spec 02 only lists `POST /users` and
  `GET /users/:id`) — flagged and removed per explicit instruction; a
  "list all users" endpoint, if ever needed, will come from its own spec
  decision.
- **Notes:** Two assumptions made where the spec was silent, both
  consistent with its own stated patterns rather than picked arbitrarily:
  (1) `GET /users/:id/followers` returns `{ followerCount, followerIds }`
  — spec said "count and/or list" and acceptance criteria requires data
  usable for verifying fan-out targets (spec 05), so both are included.
  (2) Duplicate _username_ on `POST /users` returns `BadRequestException`
  (catching Prisma's `P2002`), mirroring the exact pattern the spec
  specifies for duplicate follows, even though the spec's "Error handling"
  section only calls this out explicitly for follows. `GET /users/:id` and
  `GET /users/:id/followers` both 404 via `NotFoundException` on a missing
  user, standard REST behavior not spelled out in the spec's error-handling
  section but consistent with it. Added after the original 8-item scope was
  found to be missing a user/follow-graph module, which posts and fan-out
  both depend on. Caused specs 03–08 to renumber to 03–09.

### 03 - posts-module

- **Status:** Done
- **What was built:** `PostsModule` (`POST /posts`, `GET /posts/:id`) as a
  self-contained business module importing `PrismaModule` directly, no
  cross-module service calls. Added the `Post` model to `schema.prisma`
  (uuid PK, `authorId` FK → `User`, `content`, `createdAt`) plus the
  `posts Post[]` relation field on `User`, exactly per spec. `CreatePostDto`
  validates `authorId` as a required UUID and `content` as a required
  non-empty string capped at 500 chars. `PostsService.createPost` looks up
  the author via `PrismaService.user.findUnique` first and throws
  `NotFoundException` on a miss (mirroring spec 02's
  `FollowsService.createFollow` pattern for `followerId`/`followingId`)
  before inserting the post; `findById` follows the same
  find-or-`NotFoundException` pattern as `UsersService.findById`. No Kafka
  publishing — persistence only, per this spec's explicit scope boundary
  with spec 04. Unit tests added (`posts.service.spec.ts`, mocking
  `PrismaService`, 4 tests) covering both the not-found and happy paths for
  `createPost` and `findById`. Verified against the live stack: user
  creation → valid post creation (201), non-existent-but-well-formed
  `authorId` (404), malformed `authorId`/missing `content` (400 validation
  errors), `GET /posts/:id` happy path (200) and 404 all exercised manually
  via curl against a running instance; full `nest build` and `vitest run`
  (20 tests across all specs) also pass clean.
- **Deviations from spec:** None from the spec's own scope. One
  implementation-detail naming fix: `PostsController` imports both the Nest
  `@Post()` decorator and the Prisma `Post` model type, which collide by
  name — the decorator import is aliased to `HttpPost` (matching the
  pattern already used for the Prisma `Post` type elsewhere), a mechanical
  fix with no scope impact.
- **Notes:** Found and flagged a migration/DB drift before writing any spec
  code: the dev Postgres database already had a `Post` table and a
  `_prisma_migrations` row (`20260916191442_add_posts`, applied
  2026-09-16 19:14:42) matching this spec's exact schema, but the
  corresponding `migration.sql` file was missing from
  `prisma/migrations/` on disk (only an empty, untracked directory of that
  name remained) and `schema.prisma` on disk had no `Post` model —
  apparent leftover from an earlier, incomplete session that ran
  `prisma migrate dev` but never got the migration file saved. `prisma
migrate dev` refused to proceed and offered only `prisma migrate reset`,
  which would have dropped the dev DB's existing data (7 Users, 2 Follows
  at the time). Flagged to the human per `ai-workflow-rules.md` rather than
  resolving unilaterally; approved path was to hand-write a
  `migration.sql` matching the schema already applied (verified via
  `\d "Post"` in the container) under the existing migration name — no
  `prisma migrate reset`, no data loss, `prisma migrate status` confirmed
  in sync afterward.

  **Post-review fix (error handling, not connection lifecycle):** the
  human asked for the same cold-start resilience treatment already applied
  to Redis/Kafka/Elasticsearch to be _investigated_ for Prisma, but
  explicitly not applied the same way, since Postgres is the source of
  truth and a write/read must still fail when it's unreachable — only the
  failure's shape was the actual bug. Investigated `PrismaService.onModuleInit`
  first, per the human's request to confirm what it actually does: it
  calls `await this.$connect()` and logs success immediately after — and
  with `@prisma/adapter-pg`, `$connect()` doesn't verify a real connection
  at all, because the underlying `pg.Pool` connects lazily on its first
  query. Confirmed live: `[PrismaService] Connected to Postgres via Prisma`
  logged even with the Postgres container stopped. This log's honesty
  wasn't fixed (out of scope — the human asked to confirm the behavior and
  fix the _downstream_ error shape, not change Prisma's connection
  lifecycle to match Redis/Kafka/ES; flagging that mismatch here rather
  than silently also changing `onModuleInit`). The actual query failure —
  confirmed live — surfaces as a `PrismaClientKnownRequestError` with
  `code: 'ECONNREFUSED'` (the raw pg/Node driver error code, not one of
  Prisma's own P-prefixed codes — a consequence of using `@prisma/adapter-pg`
  rather than Prisma's Rust query engine), which was previously uncaught,
  reaching Nest's default handler as a generic 500 "Internal server error"
  with a stack trace. Fixed by adding `src/prisma/prisma-connection-error.ts`
  (`isPrismaConnectionError`, checking for `PrismaClientInitializationError`
  or a `PrismaClientKnownRequestError` with a network-failure code —
  `ECONNREFUSED`/`ETIMEDOUT`/`ECONNRESET`/`ENOTFOUND`) and
  `src/common/filters/prisma-exception.filter.ts` (`PrismaExceptionFilter`,
  `@Catch(Prisma.PrismaClientKnownRequestError, Prisma.PrismaClientInitializationError)`,
  extending Nest's `BaseExceptionFilter`), registered application-wide via
  `APP_FILTER` in `CommonModule` (previously empty). A connectivity error
  now gets a deliberate `ServiceUnavailableException` (503, "Database is
  temporarily unavailable"); anything else matching those two Prisma error
  classes (e.g. an unhandled error code this fix doesn't specifically
  target) still falls through to `super.catch()` — Nest's own default
  handling, unchanged — so the blast radius is limited to exactly the
  connectivity case. This is deliberately a shared, cross-cutting fix
  rather than duplicated try/catch in `PostsService`,
  `UsersService`, and `FollowsService` individually: errors those services
  already translate themselves (e.g. `P2002` → `BadRequestException`) are
  caught inside the method before this filter ever sees them, so existing
  behavior there is untouched — verified live that a duplicate username
  still returns 400, not 503. Added `prisma-connection-error.spec.ts` (8
  tests) and `prisma-exception.filter.spec.ts` (3 tests) — 61 tests passing
  across all spec files, `tsc --noEmit` clean. Verified live end-to-end:
  with the Postgres container stopped, a fresh `npm run start` still
  booted cleanly (`[PrismaService] Connected to Postgres via Prisma` still
  logs — the lazy-pool behavior above, unchanged); `POST /users`,
  `POST /posts`, and `GET /users/:id` (an existing user, verified before
  stopping Postgres) each returned a clean
  `{"message":"Database is temporarily unavailable","error":"Service
Unavailable","statusCode":503}` instead of a stack-trace-shaped 500,
  with `[PrismaExceptionFilter] Postgres is unreachable` logged for each;
  starting Postgres back up resumed all three endpoints immediately with
  no app restart (confirmed via a fresh `POST /users` → 201, `GET
/users/:id` → 200, `POST /posts` → 201).

- **Deviations from spec:** None — Postgres is still required for every
  path that touches it, exactly as before; only the failure response
  shape changed.

### 04 - kafka-producer

- **Status:** Done
- **What was built:** `KafkaService` (`src/kafka/kafka.service.ts`) producer
  updated per spec: `idempotent: true` on producer creation, and every
  `publish()` sends with `acks: -1` (KafkaJS's numeric equivalent of the
  spec's `acks: 'all'` — kafkajs's `send()` type takes a number, not the
  string `'all'`; -1 requests ack from every in-sync replica and is also
  required by kafkajs whenever `idempotent: true` is set). Connection
  lifecycle (`onModuleInit`/`onModuleDestroy`) was already in place from
  spec 01 and already fails loudly on bootstrap connect errors (no
  try/catch), matching this spec's requirement unchanged.
  `PostsService.createPost` (spec 03) now publishes a `post.created` event
  to `KafkaService.publish()` after the Postgres write succeeds, with the
  exact contract from architecture-context.md (`postId`, `authorId`,
  `createdAt` as an ISO string via `post.createdAt.toISOString()`). The
  publish call is wrapped in try/catch inside `PostsService` (not
  `KafkaService`) per the spec's error-handling section: failures are
  logged via `Logger` with the `postId` and the error, then swallowed —
  never thrown to the controller, never rolling back the already-committed
  post. `PostsModule` now imports `KafkaModule`. `KafkaService.publish` was
  made generic (`publish<T extends Record<string, unknown>>`) purely to
  satisfy strict-mode structural typing for the event payload type — no
  behavior change. Unit tests added to `posts.service.spec.ts` (mocking
  `KafkaService`): publish is not called when author lookup 404s, the
  event payload matches the contract, and `createPost` still resolves with
  the post when `kafka.publish` rejects — 22 tests passing across all spec
  files, `nest build` and `tsc --noEmit` both clean.
  Verified against the live stack end-to-end: `POST /posts` produces a
  `post.created` message on the topic matching the contract exactly
  (confirmed via `kafka-console-consumer`); killing the Kafka container and
  calling `POST /posts` still returned 201 (post persisted in Postgres) and
  logged a clear `[PostsService] Failed to publish post.created event for
post <id>` error line; restarting Kafka and creating a new post
  afterward published successfully again immediately, with no producer
  crash or stuck state from the earlier failure.
- **Deviations from spec:** None from the spec's own scope.
- **Notes:** Flagged (not silently resolved) during verification: with
  Kafka killed, `POST /posts` still returned 201 as required, but took
  ~17s to do so — KafkaJS's default producer retry policy (5 retries,
  exponential backoff) runs _inside_ the single `producer.send()` call
  before it finally rejects, and `PostsService` awaits that call before
  responding. This isn't `PostsService` adding its own retry loop (the
  spec's "not retried synchronously inside the request" line, read
  literally, is about not wrapping `kafka.publish()` in manual retry logic,
  which this implementation doesn't do), but it does mean a real request
  can block for several seconds when Kafka is down, which is in tension
  with the architecture's stated goal of not coupling post-creation latency
  to Kafka's health. This spec's "Producer configuration" section only
  locks `idempotent: true`, `acks: 'all'`, and single-partition — it says
  nothing about retry count or request timeout, so tuning those down
  (e.g. `retry: { retries: 0 }` or a short `requestTimeout`) would be
  adding a config decision outside this spec's explicit scope. Left as
  KafkaJS defaults pending a decision from the human on whether to
  fast-fail instead; acceptance criteria as written are met either way.

  **Post-review fix (structural):** mirroring the RedisService fix logged
  under spec 05, the human found `KafkaService.onModuleInit` had the
  identical bug: `await this.producer.connect()` before resolving meant a
  Kafka-never-up cold start blocked/crashed Nest's bootstrap, breaking
  unrelated paths like `GET /users` that never touch Kafka. Investigating
  the fix surfaced a real difference from the Redis case: ioredis retries a
  failed connection forever in the background by default, but kafkajs's
  own `connect()` retrier is bounded (5 attempts, exponential backoff, then
  a permanent rejection — confirmed by reading
  `node_modules/kafkajs/src/retry/index.js` and
  `node_modules/kafkajs/src/cluster/brokerPool.js`), and a producer that
  has never once connected successfully rejects every `send()` immediately
  with `KafkaJSError('The producer is disconnected')` rather than trying
  the network (`node_modules/kafkajs/src/producer/messageProducer.js`) —
  so a bare fire-and-forget `.catch()` (enough for Redis) would leave the
  producer permanently stuck after its first 5 failed attempts, with no
  path back even once Kafka came up. Fixed by wrapping `producer.connect()`
  in an unbounded loop (`connectProducerWithRetry`, 5s between attempts)
  run from `onModuleInit` without being awaited, so bootstrap never blocks
  on it; success is now logged via the producer's own `CONNECT`
  instrumentation event (fires on every successful connect, first or
  later) rather than the line after the removed `await`. This also
  surfaced a second, related instance of the same bug: `FanoutConsumer`
  (spec 05) awaits `KafkaService.subscribe()`, which itself awaited
  `consumer.connect()` — so a Kafka-down cold start would still block
  bootstrap via the consumer path even after fixing the producer alone.
  Flagging this rather than silently expanding scope: fixed it anyway,
  since it lives in the same file the human named and is required for the
  ticket's own acceptance criteria (`GET /users` working on a Kafka-down
  boot) to actually hold — `subscribe()` now pushes the consumer for
  shutdown tracking immediately and runs its own connect/subscribe/run
  attempt through the same unbounded retry loop
  (`runConsumerWithRetry`), without the caller awaiting completion. A
  `shuttingDown` flag (set in `onModuleDestroy`) stops both retry loops
  from scheduling further attempts after an intentional shutdown, so
  neither loop outlives the app closing (no equivalent hazard exists on
  the ioredis side, since `client.disconnect()` already halts its internal
  retryStrategy on its own). Added `kafka.service.spec.ts` (8 tests, none
  existed before), using fake timers to advance the retry loop
  deterministically: producer connect doesn't block/throw when Kafka is
  down, keeps retrying until connected then stops, logs via the `CONNECT`
  event on first connect and reconnect, and stops retrying after
  `onModuleDestroy`; `subscribe()` resolves without waiting on the
  consumer, wires `connect`/`subscribe`/`run` correctly, forwards parsed
  messages to the handler, and retries until the consumer starts running —
  41 tests passing across all spec files, `tsc --noEmit` clean. Verified
  live end-to-end: with the Kafka container stopped, a fresh `npm run
start` logged `Nest application successfully started` and `Application
is running on port 3000` while kafkajs's own connection-error logs
  repeated in the background; `POST /users` (200 on the following `GET
/users/:id`) and `POST /posts` (200 on the following `GET /posts/:id`)
  both worked normally. Starting the Kafka container afterward (no app
  restart) produced `[KafkaService] Consumer feed-fanout-consumer
subscribed to post.created` and `[KafkaService] Connected to Kafka`, and
  a subsequent `POST /posts` published successfully with no "Failed to
  publish" error logged.

- **Deviations from spec:** None — same reasoning as the Redis fix under
  spec 05: spec 04's acceptance criteria describes the happy-path
  definition of a successful connection, not a requirement that a failed
  one must block bootstrap.

  **Post-review fix (log noise):** the retry loops above made a real
  Kafka outage very noisy: kafkajs's own default console logger repeats
  `[Connection] Connection error` and `[BrokerPool] Failed to connect to
seed broker` once per internal sub-attempt of its own bounded connect
  retrier, on top of `KafkaService`'s own one-line-per-outer-attempt
  summary — redundant once that summary exists. The human asked for this
  fixed via kafkajs's log configuration specifically, not by widening the
  retry delay (retry timing was to stay unchanged), and asked to keep
  `KafkaService`'s own retry-attempt/success log lines exactly as they
  are. A blanket `logLevel` cutoff couldn't isolate just these two lines,
  since kafkajs logs other, non-redundant things at the same ERROR level
  (e.g. a running consumer's own crash/restart messages from kafkajs's
  independent built-in crash-restart handling, which is a real signal
  worth keeping) — confirmed by reading
  `node_modules/kafkajs/src/network/connection.js` and
  `.../cluster/brokerPool.js` for the exact logger namespaces
  (`'Connection'`, `'BrokerPool'`) these two messages are logged under.
  Implemented a custom `kafkaLogCreator` (exported from `kafka.service.ts`
  for direct testing) passed as the `Kafka` client's `logCreator` option:
  it drops any log entry whose namespace is `Connection` or `BrokerPool`
  and otherwise reproduces kafkajs's default console format unchanged
  (byte-for-byte JSON shape, `[Namespace] message` prefix, same
  info/warn/error/debug → console method dispatch), so every other
  kafkajs-emitted log (consumer crash/restart, group rebalance info, etc.)
  still prints exactly as before. Added 3 tests to
  `kafka.service.spec.ts` (44 tests total across all spec files now):
  suppresses both named namespaces, passes through another namespace at
  ERROR level with the exact expected JSON shape, and dispatches an INFO
  entry to `console.info`. Verified live end-to-end: with the Kafka
  container stopped, a fresh boot produced zero `[Connection]`/
  `[BrokerPool]` lines while `KafkaService`'s own "Failed to connect to
  Kafka producer; retrying shortly" / "Failed to start consumer ...;
  retrying shortly" lines printed as before; starting Kafka afterward
  showed the genuinely useful kafkajs-native
  `[Consumer] Starting` / `[ConsumerGroup] Consumer has joined the group`
  INFO lines passing through untouched, immediately followed by
  `KafkaService`'s own `Connected to Kafka` / `Consumer
feed-fanout-consumer subscribed to post.created` lines — still zero
  suppressed-namespace noise throughout.

- **Deviations from spec:** None.

  **Post-review fix (send-path latency — required two attempts):** the
  human flagged that `POST /posts` was taking 20+ seconds to respond when
  Kafka was unreachable — the exact synchronous-retry-inside-the-request
  problem spec 04 already calls out as unwanted, just happening invisibly
  via kafkajs's own default producer retry rather than any code this
  project wrote.

  _First attempt (insufficient — corrected same session):_ set the
  producer's own `retry: { retries: 1 }`, since `retries: 0` outright
  (the literal ask) throws at construction for an idempotent producer
  ("Idempotent producer must allow retries to protect against transient
  errors" — confirmed directly against the installed kafkajs) — flagged
  to the human, who chose `retries: 1` over dropping `idempotent: true`.
  Live verification of _that_ fix still showed ~21s, disproving it before
  it was reported as done. Root cause, found by reading
  `node_modules/kafkajs/src/producer/sendMessages.js` and
  `.../cluster/brokerPool.js`: a failed `send()` on an already-connected
  producer doesn't consult the producer's own retry option at all for a
  full disconnect — it first tries `cluster.connect()` again, which uses
  the separate _client-level_ `retry` (still kafkajs's default 5 retries,
  ~10s), and the resulting `KafkaJSNumberOfRetriesExceeded` is
  unconditionally non-retriable, so the producer-level retry count never
  even gets consulted. This is the same client-level setting
  `connectProducerWithRetry`/`runConsumerWithRetry` (this spec's earlier
  fix) wrap, which the human had asked to leave untouched — flagged as a
  new conflict rather than silently overridden; human chose to lower the
  shared client-level retry anyway, judging the effect on the two loops
  (each attempt now fails in ms instead of ~10s, no change to their
  retry-forever behavior or 5s spacing) a net improvement, not a
  regression.

  _Second attempt (verified working):_ client-level `retry: { retries: 0
}` on the `Kafka` client construction, **plus** keeping the producer-
  level `retry: { retries: 1 }` from the first attempt — dropping the
  producer-level override once the client-level change landed reintroduced
  the exact same construction-time crash as the very first attempt,
  because `Kafka.producer()` merges the client-level retry in as this
  producer's own base default (`{ ...clientRetry, ...producerRetry }`,
  `node_modules/kafkajs/src/index.js`'s `producer()` method) — without an
  explicit override the producer would silently inherit the client's new
  `retries: 0`. Caught this by actually booting the app after the change
  rather than trusting the type-check and unit tests (which don't
  exercise real kafkajs), before reporting anything to the human.
  Verified both values are needed together directly against the installed
  kafkajs (`kafka.producer({ idempotent: true, retry: { retries: 1 } })`
  on a client constructed with `retry: { retries: 0 }` — no throw).
  Verified live end-to-end, three scenarios against a real Kafka
  container: (1) app booted with Kafka already down, `POST /posts` →
  201 in ~74ms (this path fails even faster than the other two, via
  `messageProducer.js`'s own `connectionStatus` check, since the producer
  never reached `CONNECTED` at all) with `[PostsService] Failed to publish
... KafkaJSError: The producer is disconnected` logged; (2) producer
  already connected, Kafka stopped mid-flight, `POST /posts` → 201 in
  ~36ms with `[PostsService] Failed to publish ...
KafkaJSNonRetriableError: Connection error:` logged (matches the
  originally-reported scenario exactly); (3) Kafka back up, `POST /posts`
  → 201 in ~59ms with no failure logged. Baseline with Kafka up throughout
  (no restart) was ~43-53ms before any outage, confirming the fix adds no
  meaningful overhead to the happy path. `nest build`/`tsc --noEmit` clean,
  44 tests passing (unchanged — the mocked-`kafkajs` unit tests don't
  exercise this real-library interaction, which is exactly why the live
  verification mattered here).

- **Deviations from spec:** None.

  **Post-review fix (consumer restart storm — regression from the
  send-latency fix above):** the human confirmed a real regression from
  the client-level `retries: 0` set in the previous entry. It was applied to
  the one shared `Kafka()` client, so it also governed the *consumer*:
  kafkajs's built-in crash-restart waits `e.retryTime` before restarting
  (`consumer/index.js:293`), which comes from the cluster-level retrier — and
  with `retries: 0` that collapsed from 5-13s to ~300ms. Measured during a
  5-minute outage: **982 consumer restarts and ~5,600 log lines** (~3
  restarts/second, each with a stack trace), hammering the broker. It
  self-healed, so the earlier "Kafka didn't reconnect" report was not a
  functional failure (both cold-start and mid-flight recovery worked) — but
  the storm was real. Also confirmed the recovery was invisible: the loops
  that print `Connected to Kafka`/`subscribed to` exit after first success,
  so a consumer recovering through kafkajs's own crash-restart logged
  nothing from this service.
  *Was a second client actually necessary? Verified, not assumed:* every
  `producer()`/`consumer()` builds its own `Cluster` from the client
  constructor's `retry` alone (`node_modules/kafkajs/src/index.js`,
  `CREATE_CLUSTER`) — no per-producer/per-consumer override exists. Probed
  empirically as well: on a shared `retries: 0` client, a consumer created
  with `retry: { initialRetryTime: 3000 }` honored it for the first restart
  only, then fell back to ~300ms (23 restarts in 14s). So `KafkaService` now
  builds two clients from one shared base config: `producerClient` with
  `retry: { retries: 0 }` (the producer keeps its explicit `retries: 1` for
  the idempotent-producer minimum) and `consumerClient` with kafkajs's
  default retry; `createConsumer` uses the latter. New
  `logRecoveryAfterCrash`, registered per consumer in `subscribe()`: a
  `CRASH` event arms a flag and the next `GROUP_JOIN` logs `Consumer
  {group} recovered after a crash and rejoined the group for {topic}` — the
  flag matters because `GROUP_JOIN` also fires for the first join and for
  ordinary rebalances, neither of which is a recovery. `kafka.service.spec.ts`
  gained 5 tests (mock now records each `new Kafka()` config): producer
  client has `retries: 0`, consumer client has none, the split is per-role,
  producer keeps `retries: 1`, and recovery logging fires once per crash and
  not for first joins or later rebalances — 75 tests passing, `tsc --noEmit`
  clean. Verified live, with exactly one consumer-group member present
  throughout (checked against the broker, since stray `nest start --watch`
  processes were a known confound): **Kafka stopped ~2 minutes with the app
  running** — 7 consumer restarts (was ~390 at the old rate) with delays
  300 → 7380 → 8380 → 7644 → 14512 → 6632 → 11008ms, 85 log lines total, and
  producer fail-fast preserved (`POST /posts` mid-outage: 201 in 18ms, one
  "Failed to publish" logged); after starting Kafka, `Consumer … recovered
  after a crash and rejoined the group` logged ~33s later (Kafka's own boot
  time), group `Stable`/1 member, publish and fan-out worked. **All four
  stopped then started together, app running** — recovery line ~33s after
  start, publish and fan-out worked, 4 restarts / 313 log lines across the
  whole scenario. **App cold-started with all four down, then all started**
  — producer loop retried every 5s, then `Connected to Kafka` and
  `subscribed to post.created` both logged, group `Stable`, publish and
  fan-out worked. **Remaining gap, not fixed:** the *producer* still
  recovers silently in the mid-flight case (it reconnects lazily on its next
  `send()`, and nothing logs it); a publish attempted during the outage is
  dropped (logged, per spec 04 — no outbox, which is future scope).
- **Deviations from spec:** None. Spec 04's and spec 05's own text was
  updated to record the split-client requirement (spec 04's `retries: 0`
  bullet had said "client-level" without saying whose client).

### 05 - kafka-consumer-fanout

- **Status:** Done
- **What was built:** `KafkaService` gained a generic `subscribe<T>(groupId, topic, onMessage)`
  helper (connects a consumer, subscribes, JSON-parses each message, forwards
  it to the caller's handler, tracks the consumer so `onModuleDestroy`
  disconnects it) — pure wiring, no knowledge of `post.created` or fan-out.
  `FeedModule` now owns `FanoutConsumer` (`src/feed/fanout-consumer.ts`,
  named per the exact filename example in `code-standards.md`), which on
  `onModuleInit` calls `kafka.subscribe('feed-fanout-consumer', 'post.created', ...)`
  and, per message, calls `FollowsService.getFollowerIds(authorId)` then
  `RedisService.zAdd('feed:{followerId}', score, postId)` for every follower
  — unconditionally, no celebrity check. `FollowsService` is now exported
  from `FollowsModule` (previously private to it) so `FeedModule` can inject
  it; `FeedModule` also now imports `KafkaModule` and `RedisModule`. Errors
  from `getFollowerIds` are caught/logged with `postId` and abort just that
  message's fan-out (no throw, no crash); each follower's `zAdd` failure is
  caught/logged individually so one bad write doesn't abort the rest.
  Completion is logged as `Fanned out post {postId} to {n}/{total} followers`.
  Unit tests added (`fanout-consumer.spec.ts`, 6 tests, mocking `KafkaService`/
  `FollowsService`/`RedisService`): subscribe wiring, multi-follower fan-out,
  zero-follower no-op, follower-lookup failure swallowed, one-bad-write
  doesn't block the rest, and reprocessing the same message sends the same
  idempotent write twice rather than a duplicate-producing one — 28 tests
  passing across all spec files, `tsc --noEmit` and `nest build` both clean.
  Verified against the live stack: `POST /posts` from an author with two
  followers resulted in the post ID appearing in both `feed:{followerId}`
  sorted sets (`redis-cli ZRANGE ... WITHSCORES`) with a numeric score; a
  post from a followerless author produced zero new Redis keys, not a
  crash; manually re-publishing the identical `post.created` message via
  `kafka-console-producer` left `ZCARD feed:{followerId}` unchanged at 1 —
  all three acceptance criteria confirmed directly against Redis state.
- **Deviations from spec:** None from the spec's own scope. One ambiguity
  resolved and flagged rather than picked silently: the spec's fan-out step
  reads `RedisService.zAdd('feed:{followerId}', createdAt, postId)`, but
  `RedisService.zAdd`'s existing signature (locked in spec 01) takes a
  numeric `score`, and the event's `createdAt` (per the spec 04/
  architecture-context.md contract) is an ISO string, not a number. Used
  `new Date(createdAt).getTime()` (epoch ms) as the score, matching
  architecture-context.md's Redis key structure note ("score = post
  timestamp") literally rather than passing the string through. No other
  interpretation makes the existing `zAdd` type-check.
- **Notes:** During live verification, a leftover `npm run start` invocation
  (started to test in a clean process) collided on port 3000 with an
  already-running `nest start --watch` instance from earlier in the session,
  briefly joining a second consumer into the `feed-fanout-consumer` group
  before crashing on the port conflict — this triggered a consumer-group
  rebalance that swallowed the first round of test messages (empty Redis
  result, not a code defect). Confirmed by retesting against only the
  pre-existing instance, which fanned out correctly; no code change was
  needed. The stray process was not started deliberately and exited on its
  own (crash, not killed).

  **Post-review fix:** the human tested resilience to Redis being down
  mid-fanout and found connection-level failures surfacing as raw
  `[ioredis] Unhandled error event` console warnings instead of going
  through `RedisService`'s own logging, because the ioredis client had no
  `.on('error', ...)` listener attached — a gap against code-standards.md's
  "no silent/unhandled errors" intent and spec 05's error-handling section.
  Fixed by attaching `this.client.on('error', (error) =>
this.logger.error('Redis client error', error))` in `RedisService`'s
  constructor, alongside client creation. Minor mismatch per
  ai-workflow-rules.md (missing log line via the wrong channel) — patched
  in place, not regenerated. Re-verified live: stopping Redis now produces
  repeating `[RedisService] Redis client error` lines through Nest's
  `Logger` on each reconnect attempt, with no unhandled-event warning.

  **Post-review fix (structural):** the human found that if Redis is
  unreachable at application startup (never came up at all, not just "was
  up, then went down"), the app either crashed or failed to accept any
  requests — including `POST /posts`, which never touches Redis — violating
  the fail-open principle already proven for Kafka at the request-path
  level in spec 04. Root cause: `RedisService.onModuleInit` did
  `await this.client.connect()` before resolving, so a failed initial
  connection rejected `onModuleInit` itself and blocked/crashed Nest's
  bootstrap. Per ai-workflow-rules.md's mismatch-handling guidance this was
  treated as a structural fix to the connection lifecycle, not a one-line
  patch: `onModuleInit` no longer awaits the connection — it fires
  `this.client.connect().catch(() => undefined)` (the `.catch` only exists
  to prevent an unhandled-rejection warning from that one explicit call;
  actual error logging still goes through the existing `'error'` listener)
  and returns synchronously, so Nest's bootstrap never waits on Redis.
  Verified against ioredis's own source
  (`node_modules/ioredis/built/redis/event_handler.js`) that reconnection
  is driven independently by the stream's `closeHandler` calling the
  client's `retryStrategy` (exponential backoff, default cap 5s + jitter),
  not by whether the original `connect()` promise was awaited — so
  reconnection behavior is unaffected by this change. Added a `'ready'`
  listener (fires on first connect and every subsequent reconnect) to
  replace the success-log line that used to run after the removed
  `await`. Added `redis.service.spec.ts` (5 tests, none existed before)
  covering: `onModuleInit` doesn't throw/reject when `connect()` rejects,
  the `'ready'`/`'error'` listeners log through `Logger`, `onModuleDestroy`
  disconnects, and `zAdd`/`zRange` still delegate correctly — 33 tests
  passing across all spec files, `tsc --noEmit` clean. Verified live end-to-
  end: with the Redis container stopped, a fresh `npm run start` logged
  `Nest application successfully started` while `[RedisService] Redis
client error` repeated in the background, and `POST /posts` (plus
  `POST /users`, `POST /follows`) returned 201 normally; starting the Redis
  container afterward (no app restart) produced `[RedisService] Connected
to Redis` and a subsequent post's fan-out appeared correctly in the
  follower's `feed:{userId}` sorted set — notably, a post created _while_
  Redis was still down also showed up after reconnect, since ioredis's
  default offline command queue held that `zAdd` until the connection came
  back, rather than dropping it.

- **Deviations from spec:** None — spec 01's acceptance criteria ("Redis —
  `ioredis`'s `.connect()` resolves... logs a clear success line on boot")
  describes the happy-path definition of a successful connection, not a
  requirement that a failed connection must block bootstrap, so this fix
  doesn't contradict it.

### 06 - feed-read-endpoint

- **Status:** Done
- **What was built:** `GET /feed?userId={userId}&limit={limit}&offset={offset}`
  in the existing `feed` module. `FeedController` validates query params via
  a new `GetFeedDto` (`userId` required UUID; `limit` optional, default 20,
  `@Max(50)`; `offset` optional, default 0, `@Min(0)`) and delegates to
  `FeedService.getFeed`. `FeedService` (1) calls `UsersService.findById`
  (now exported from `UsersModule`) to validate `userId`, letting its
  existing `NotFoundException` propagate; (2) calls the new
  `RedisService.zRevRange('feed:{userId}', offset, offset + limit - 1)`
  (added alongside the existing `zRange`, same thin generic-wrapper pattern)
  to get post IDs newest-first, returning `[]` immediately if none; (3)
  hydrates via the new `PostsService.findManyByIds` (a plain
  `prisma.post.findMany({ where: { id: { in: ids } } })`, no ordering
  promised, now exported from `PostsModule`); (4) re-orders the hydrated
  posts to match the Redis ID order (via a `Map` lookup keyed by post ID)
  before mapping each to the spec's response shape
  (`{ postId, authorId, content, createdAt }`, `createdAt` as
  `.toISOString()` — note the response uses `postId`, not the Prisma model's
  `id`). A Redis read failure is caught, logged, and rethrown as
  `InternalServerErrorException` (500) — no empty-array fallback. No
  Postgres access from `feed` beyond the `PostsService` call — no direct
  `PrismaService` injection in this module, per the spec's module-boundary
  requirement. No celebrity read-time merge (spec 09, untouched). Unit tests
  added: `feed.service.spec.ts` (6 tests: not-found propagation, empty
  Redis result short-circuits before hydration, correct offset/limit window
  passed to `zRevRange`, re-ordering hydrated results against
  deliberately-scrambled Postgres return order, dropping a post ID with no
  matching Postgres row instead of throwing, Redis failure surfaces as 500);
  `redis.service.spec.ts` gained a `zRevRange` delegation test;
  `posts.service.spec.ts` gained a `findManyByIds` test — 69 tests passing
  across all spec files, `tsc --noEmit` and `nest build` both clean.
  Verified against the live stack end-to-end: created an author, a
  follower, and a follow relationship, then three posts (fanned out via the
  existing spec-05 consumer); `GET /feed` for the follower returned all
  three newest-first; `limit=1` with `offset=0/1/2` paged through them one
  at a time in the same order; the author's own feed (no one posts to it)
  returned `[]`/200; a random non-existent `userId` returned 404; `limit=51`
  and `offset=-1` both returned 400 with the `class-validator` message;
  omitting `userId` returned 400. Also verified the Redis-down case
  specifically: stopping the Redis container mid-session made `GET /feed`
  return a clean `{"statusCode":500,"message":"Failed to read
feed",...}` instead of a stack trace or a silent `[]`, and restarting
  Redis immediately restored correct, correctly-ordered results with no app
  restart needed.
- **Deviations from spec:** None. One implementation detail the spec didn't
  specify, flagged here rather than picked silently: whether `limit=0` or a
  non-integer `limit`/`offset` should be accepted. The spec's error-handling
  section only calls out "`limit` above the max" and "a negative `offset`"
  as explicit 400 cases. Added `@IsInt()` and `@Min(1)` on `limit` (on top
  of the spec's own `@Max(50)`) since a `limit` of 0 or negative doesn't
  correspond to any sensible page size and the endpoint's stated purpose is
  "number of posts to return" — treated as a reasonable interpretation of
  the existing constraint rather than a new one, not as scope creep, but
  called out per ai-workflow-rules.md's ambiguity-flagging guidance.
- **Notes:** `PostsModule` and `UsersModule` now both export their service
  (`exports: [PostsService]` / `exports: [UsersService]`), mirroring the
  pattern `FollowsModule` already used for spec 05's `FanoutConsumer` — pure
  wiring needed for `FeedModule` to consume both via their exported
  providers, not a scope change. A silent design choice worth surfacing:
  `FeedService.getFeed` drops any post ID present in Redis but missing from
  Postgres's `findMany` result (e.g. would happen if a post were ever
  deleted) rather than throwing or leaving a hole — untestable as a live
  scenario right now since there's no delete-post endpoint anywhere in the
  locked MVP scope, but included as a defensive guard since Postgres's `in`
  filter naturally returns fewer rows than requested IDs if any are
  missing, and silently including `undefined` in the response would be
  worse than silently omitting a stale ID.

  **Post-review fix (latency):** the human found `GET /feed` took 75+
  seconds to return its 500 with Redis down — the spec's "500, no silent
  empty array" behavior was right, but it arrived only after ioredis had
  parked the command on its offline queue (`enableOfflineQueue` defaults to
  `true`) and waited for `maxRetriesPerRequest` (default 20) reconnect
  attempts to fail — 21 attempts at ioredis's default backoff (50ms doubling
  to a 5s cap) is ~76s (confirmed in `node_modules/ioredis/built/redis/
  event_handler.js`'s `closeHandler` and `Redis.js`'s `sendCommand`).
  Reproduced in isolation first: default options rejected after **70.6s**
  with `MaxRetriesPerRequestError`. Fixed with `enableOfflineQueue: false`
  in `RedisService`'s client options, so a command issued while there's no
  live connection is rejected immediately. `maxRetriesPerRequest: 0` was
  considered and rejected: it only flushes the queue on the *next*
  reconnect attempt, so a command could still wait up to a full backoff
  interval (5s+). Reconnection itself is unaffected (`retryStrategy` still
  retries in the background). Added a `redis.service.spec.ts` test pinning
  the option (the mocked ioredis can't exercise the real behavior) — 70
  tests passing, `tsc --noEmit` clean. Verified live: isolated fail-fast
  rejection in **0ms**; `GET /feed` with Redis stopped returned the spec's
  500 in **15ms** right after the stop and **11ms** ~13s later (deep in
  backoff) with the `FeedService` error logged, `GET /users/:id` unaffected;
  restarting Redis logged `Connected to Redis` with no app restart, and
  `GET /feed` plus a new post's fan-out worked immediately after.
  **Tradeoff to be aware of (not new scope):** the offline queue was also
  silently replaying spec-05 fan-out `zAdd`s issued during a short Redis
  outage (I'd noted a post created during an outage appearing after
  reconnect); with it off, those writes now fail fast and are dropped
  (per-follower error logged, as spec 05 already specifies) — a real
  replay/retry mechanism belongs to spec 09's DLQ/retry work. Also,
  commands issued before the connection is first `ready` (e.g. a request in
  the first milliseconds of boot) are rejected rather than queued.

### 07 - elasticsearch-search

- **Status:** Done
- **What was built:**
  - `ElasticsearchService` (infra) — `index()` replaced by
    `indexDocument(index, id, document)` (the old one took no document id, so
    it could not give the idempotent `postId` overwrite the spec requires; no
    other caller existed); `search(index, query, size)` now takes the limit and
    returns the typed response; new generic `createIndexIfNotExists(index,
    mappings)` (tolerates losing a creation race). No query-building or
    ranking logic in this module.
  - `SearchService` (`search` module) — implements `OnModuleInit` and
    subscribes to `post.created` via `KafkaService.subscribe` with the
    separate group `search-indexer-consumer` (verified on the broker: it and
    `feed-fanout-consumer` each show their own member). Per message:
    `PostsService.findById(postId)` for `content`, then
    `indexDocument('posts', postId, { postId, authorId, content, createdAt })`,
    then logs `Indexed post {postId}`. Any failure (post lookup or
    Elasticsearch) is caught and logged with `postId`, never thrown — no
    DLQ/retry/backpressure (spec 09). `search(q, limit)` runs
    `{ match: { content: q } }` and maps hits to the spec response shape in
    Elasticsearch's order; any failure is logged and surfaced as
    `InternalServerErrorException` (500).
  - `SearchController` — `GET /search?q=&limit=` via new `SearchPostsDto`
    (`q` required, trimmed so whitespace-only is empty; `limit` optional,
    default 20, `@Min(1)`, `@Max(50)`) — 400 via `ValidationPipe`, per
    code-standards.md's DTO rule rather than a manual check in the service.
  - `SearchModule` now imports `KafkaModule`, `ElasticsearchModule`,
    `PostsModule`.
  - Tests: `search.service.spec.ts` (12 tests: group/topic wiring, document
    shape with `postId` as id, redelivery -> same id, index created once and
    retried after failure, lookup/ES failures swallowed and logged with
    `postId`, search query/limit/ordering/empty/500 paths);
    `elasticsearch.service.spec.ts` gained tests for the client options, the
    new signatures, and `createIndexIfNotExists` — 92 tests passing across 11
    files, `tsc --noEmit` and `oxlint` clean.
- **Elasticsearch version fix (infra, applied and verified):**
  `docker-compose.yml` had pinned Elasticsearch server `8.13.4` against
  `package.json`'s `@elastic/elasticsearch ^9.5.1` client (installed
  `9.5.1` exactly). A 9.x client sends `compatible-with=9` media-type
  headers, which an 8.x server rejects with `media_type_header_exception`
  on every request that has a body (create-index, index, search) — spec 01
  only ever called `ping()` (a body-less HEAD), so it passed there and the
  mismatch stayed hidden until this spec's live verification; the mocked
  unit tests can't see it either. Fixed by bumping the compose image to
  `docker.elastic.co/elasticsearch/elasticsearch:9.5.1` — matched to the
  exact installed client version rather than floating to a newer 9.x patch
  (9.5.3 was also available), same precision as the existing `8.13.4` pin;
  confirmed the tag exists via a real `docker pull` before writing it into
  the compose file, per ai-workflow-rules.md (don't assume a version
  exists). One flagged deviation from the human's literal instruction:
  asked to run `docker compose down -v && docker compose up -d`, but `-v`
  removes every named volume in the compose file, and `postgres-data` is
  the only one — Elasticsearch has no volume mount, so its data is already
  ephemeral on any recreate regardless of `-v`. That meant `-v` bought
  nothing for the actual goal (a clean ES on the new image) but would have
  dropped all Postgres data accumulated across specs 01-06's live
  verification (users/follows/posts). Flagged to the human before running
  anything destructive; approved path was a scoped reset instead
  (`docker compose stop elasticsearch && rm -f elasticsearch && up -d
  elasticsearch`) — new container came up as `9.5.1`, empty, Postgres
  untouched. Re-ran the real `ElasticsearchService` client (no header
  override) against it: create-index, index, and search with a match query
  all succeeded.
- **Verified live end-to-end, against the running stack (after the version
  fix above):**
  - `GET /search` with no `q`, empty `q`, whitespace `q`, `limit=51`,
    `limit=0` -> 400 each.
  - With Elasticsearch stopped: `POST /posts` -> 201 in 22ms, the
    follower's Redis feed still received the post (spec 05 unaffected),
    `GET /search` -> 500 in 8ms. Elasticsearch restarted afterwards.
  - **Post becomes searchable:** created a post with distinctive content
    ("the quokka242776468 jumped over the lazy dog"); ~3s later
    `GET /search?q=quokka242776468` returned it.
  - **Full post data in the result:** the returned object's `postId`,
    `authorId`, `content`, `createdAt` matched the created post exactly
    (`GET /posts/:id`-equivalent data, not a partial projection).
  - **Idempotent redelivery, no duplicate:** rather than an offset reset
    (which needs the consumer group to have no active members, i.e.
    killing the app), redelivery was simulated the same way spec 05's
    verification did it — manually republishing the identical
    `post.created` message (same `postId`/`authorId`/`createdAt`) via
    `kafka-console-producer`. Confirmed directly against the Elasticsearch
    document: `_version` went from `1` to `2` (proving the message was
    actually reprocessed, not skipped) while `_cat/count/posts` stayed at
    `1` throughout — one document, overwritten, not duplicated.
- **Deviations from spec:** None that change scope. Assumptions and one
  correction, flagged rather than picked silently:
  1. **Fail-fast premise was wrong for `index()`/`search()`.** The brief
     assumed spec 01's Elasticsearch hardening already covered these calls.
     It did not — that fix only made the startup *ping* non-blocking. With
     the client's defaults (30s request timeout, 3 retries) measured against
     the installed 9.5.1: ~6.2s (`index`) / ~7.8s (`search`) to fail with
     nothing listening, and a hung server would multiply 30s by the retries.
     `ElasticsearchService` now constructs the client with
     `requestTimeout: 5000, maxRetries: 0` (named constants): nothing
     listening fails in 0-9ms, a hung server in ~5.5s (both measured). The
     values are my choice, not the spec's — adjust if a different bound is
     wanted. A test pins the options, since the mocked client can't exercise
     real timeouts.
  2. **Who creates the `posts` index.** The spec fixes the index shape
     (`postId`/`authorId` keyword, `content` text, `createdAt` date) but not
     who creates it; leaving it to dynamic mapping would make `postId`/
     `authorId` analyzed text. `SearchService` owns the mapping and calls
     `createIndexIfNotExists` lazily before the first index/search call
     (memoized on success, retried on failure) — lazy so Elasticsearch being
     down at boot blocks nothing.
  3. **Consumer lives in `SearchService`**, as the spec words it ("SearchService
     subscribes..."), rather than a separate `search-consumer.ts` like spec
     05's `FanoutConsumer`. Easy to split out later if wanted.
  4. **Document fields:** `authorId` and `createdAt` come from the event and
     `content` from the fetched post, following the spec's step order
     literally (the values are identical to the Postgres row).
  5. **Empty-`q` validation** is done by the DTO (`class-validator` ->
     `BadRequestException` 400) rather than an `if` in the service, per
     code-standards.md; same observable result as the spec's step 1.
  6. `limit` gets `@Min(1)` on top of the spec's default/max, mirroring the
     same call made for `GET /feed` in spec 06.
- **Notes:** During verification, several stray `nest start --watch`
  processes from earlier sessions were found running (one serving port 3000,
  auto-reloaded on the code changes above); left untouched. Kafka was not
  running at the start of this session and was started with
  `docker compose up -d kafka`. Posts created before this spec ran (and the
  one created during the Elasticsearch-down test, and during the version-fix
  verification, all pre-dating the `posts` index recreation) are not in the
  index — no backfill, per the spec's out-of-scope note. Elasticsearch is
  now on `9.5.1` (was `8.13.4`); if a future spec needs a specific ES feature,
  check against 9.5.1's behavior, not 8.x's.

### 08 - rate-limiter

- **Status:** Done
- **What was built:**
  - `RateLimitGuard` (`src/common/rate-limiter/rate-limit.guard.ts`) — a
    NestJS Guard applied only to `POST /posts` via `@UseGuards` on
    `PostsController.createPost`. `PostsService` and the controller's logic
    are untouched. It uses a fixed-window counter on `ratelimit:posts:{userId}`:
    `INCR`, then `EXPIRE` (window length) when the count is 1. A count above
    the limit throws `HttpException` 429 with the message `Rate limit
    exceeded: at most {max} posts per {window} seconds. Try again in {ttl}
    seconds.` and logs `Rate limit hit for user {userId}; retry in {ttl}s`
    as a warning. Any `RedisService` error while checking fails open: the
    request goes through and `Rate limit check failed for user {userId};
    allowing request through` is logged as a warning.
  - `RedisService` gained three thin generic wrappers, `incr`, `expire` and
    `ttl`. There is no rate-limit logic in the infra module. The guard never
    touches an ioredis client directly.
  - Config: `RATE_LIMIT_POSTS_MAX` (5) and `RATE_LIMIT_POSTS_WINDOW_SECONDS`
    (60) are added to `.env.example` and read via `ConfigService.getOrThrow`,
    the same pattern as every other config value. Anything other than a
    positive integer throws at boot.
  - `PostsModule` now imports `RedisModule`. Nest instantiates guards
    applied with `@UseGuards` inside the controller's module, so
    `RedisService` has to be resolvable there. `PostsService` still never
    uses Redis.
  - Tests: `rate-limit.guard.spec.ts` has 16 tests: first request sets the
    expiry, requests up to the limit are allowed without re-expiring, 429
    with the TTL in the message (and no `EXPIRE` on the rejection path),
    TTL `-2` reports at least 1s, fail-open (with the warning) on an `INCR`
    failure and on a `TTL` failure, the limit-hit warning, a
    missing/non-string `authorId` skips Redis, configured values are
    respected, invalid config is refused. `redis.service.spec.ts` gained an
    `incr`/`expire`/`ttl` delegation test. 109 tests pass across 12 files.
    `tsc --noEmit`, `oxlint` and `nest build` are all clean.
- **Verified live** against the running stack (app started with inline env
  vars, `.env` not touched), using `RATE_LIMIT_POSTS_MAX=5` and
  `RATE_LIMIT_POSTS_WINDOW_SECONDS=10`. The window was shortened only so the
  expiry check didn't take a minute; the defaults are unchanged.
  - A fresh user got 5 × `POST /posts` → 201, then requests 6 and 7 → 429
    (`...Try again in 10 seconds.`). Postgres held exactly 5 posts for that
    user, and the log showed exactly 5 `Indexed post` lines, so no post or
    `post.created` event was created for the rejected requests. Two `Rate
    limit hit` warnings were logged.
  - After the Redis key expired, the same user's next post → 201.
  - With the Redis container stopped, `POST /posts` → 201 in 8ms and the
    fail-open warning was logged. After Redis restarted (no app restart),
    the next post → 201 and the counter started again at 1.
  - Re-verified after removing the orphaned-key re-arm (see the review fix
    below), on port 3001: 5 × 201, then 429 × 2 (`...Try again in 10
    seconds.`), exactly 5 posts in Postgres. After the window expired → 201.
    Redis stopped → 201 in 8ms with the fail-open warning and the underlying
    `Stream isn't writeable and enableOfflineQueue options is false` error
    logged. Redis restarted → 201. The counter read 2 afterwards, not 1:
    the key from the "after window" post survived the Redis restart (Redis
    saves a snapshot on a clean stop), with its TTL still running.
- **Deviations from spec:** None in scope. These interpretations are flagged
  so they weren't chosen silently:
  1. **`userId` is read from `authorId`.** The spec says "extract `userId`
     from the request body", but `CreatePostDto` has no `userId`. The
     posting user is `authorId`, so that field is used.
  2. **Guards run before `ValidationPipe`**, so the guard sees an
     unvalidated body. When `authorId` is missing or not a non-empty
     string, the request passes the guard without touching Redis and
     `ValidationPipe` then returns its normal 400. A well-formed but
     non-existent `authorId` is still counted (it then 404s in
     `PostsService`).
  3. **Added `RedisService.ttl`.** The spec lists only `INCR`/`EXPIRE`, but
     the 429 message has to include the time left in the window, which
     needs `TTL`. `TTL` is only called on the rejection path.
  4. **Fail-open covers every Redis call in the check**, including `TTL`
     after the count is already over the limit. "Redis failure while
     checking the limit" was read as the whole check.
  5. **No `Retry-After` HTTP header.** The spec asks for retry-after context
     in the message, so it is only in the message body.
  6. **Guard placement:** `src/common/rate-limiter/` (the scaffolded
     folder), not `src/common/guards/`. Its `.gitkeep` was removed now that
     the folder has real files.

  All of the above were approved by the human on review.
- **Review fix:** the first version re-ran `EXPIRE` when a rejected request
  found a key with no TTL, as a guard against the orphaned-key lockout
  described below. The human asked for it to be removed. It only covered
  the rejection path (a user whose `EXPIRE` failed but who never went over
  the limit again would still keep a key with no TTL), and it gave the
  guard a second job. The guard is now a literal fixed-window counter,
  exactly per the spec's algorithm section. Its test was removed, and the
  429 test now also asserts that `EXPIRE` is not called when rejecting.
- **Known limitation — resolved by spec 09 Part 4:** the guard now calls
  `RedisService.incrWithExpiry`, one Lua script that does the `INCR` and
  the first-increment `EXPIRE` atomically, so a key can no longer be left
  without a TTL. Original note, kept for history: `INCR` and `EXPIRE` are two
  separate commands, not one atomic step. If `EXPIRE` fails after a
  window's first `INCR` (e.g. Redis drops between the two calls), that
  user's key never expires. Their counter then keeps climbing forever, and
  once it passes the limit they are locked out of posting until someone
  deletes the key by hand. This is rare, and it is accepted for this spec.
  The real fix is an atomic `INCR`+`EXPIRE` (e.g. a Lua script), which is a
  resilience concern in the style of spec 09, not part of spec 08.
  Side effect: for such a key, `TTL` returns `-1` and the 429 message says
  "Try again in 1 seconds", which is inaccurate.
- **Notes:** **Action needed from the human:** add `RATE_LIMIT_POSTS_MAX`
  and `RATE_LIMIT_POSTS_WINDOW_SECONDS` to your local `.env`. They are read
  with `getOrThrow`, so the app will refuse to boot without them.

### 09 - celebrity-threshold-and-resilience

- **Status:** Done — implemented in four separately committed parts
  (1: celebrity threshold + read-time merge; 2: shared retry/DLQ/idempotency
  handler; 3: `eachBatch` + concurrency cap + lag monitoring; 4: atomic
  rate-limiter window). One entry per part below, matching the commit
  history. `architecture-context.md`'s Redis key list and Kafka topics are
  updated once, in Part 4's commit.
- **Decisions approved before implementation** (proposed in the plan,
  approved by the human): per-celebrity read size is `offset + limit`
  rather than the spec's example "top 5"; the idempotency check fails open
  when Redis is down; a failed DLQ publish leaves the offset uncommitted so
  the message is redelivered; the concurrency cap applies to the writes
  within one message, with messages in a batch processed in order.

#### Part 1 — celebrity threshold + read-time merge

- **Status:** Done
- **What was built:**
  - `src/feed/celebrity-threshold.ts` (new): reads and validates
    `CELEBRITY_FOLLOWER_THRESHOLD` (positive integer via `getOrThrow`,
    refuses to boot otherwise — same pattern as spec 08's config) and
    builds the `celebrity_posts:{authorId}` key. Shared by the write and
    read sides so they always agree on who is a celebrity.
  - `FanoutConsumer`: loads the author via `UsersService.findById` first.
    `followerCount >= threshold` → one `zAdd` to `celebrity_posts:{authorId}`
    (score = post timestamp), no per-follower fan-out, logged as `Stored
    post {postId} in celebrity_posts:{authorId}; skipped per-follower
    fan-out (author has {n} followers, threshold {t})`. Below the threshold,
    spec 05's fan-out is unchanged. Errors are still logged and dropped
    (author lookup, celebrity write) — Part 2 replaces this with retry/DLQ.
  - `FeedService.getFeed`: after the user check, loads the user's followees
    (`FollowsService.getFollowingIds`, already existed from spec 02) and
    filters them to celebrities with the new
    `UsersService.findIdsWithMinFollowers(ids, threshold)` (one `findMany`).
    No celebrity followees → the spec 06 path, byte-for-byte (`zRevRange`
    over the requested window). Otherwise it reads the top `offset + limit`
    of `feed:{userId}` and of each `celebrity_posts:{authorId}` with the new
    `RedisService.zRevRangeWithScores`, merges by score newest-first,
    dedupes by postId, then applies `offset`/`limit` to the merged list.
    Hydration and the response shape are unchanged.
  - `.env.example`: `CELEBRITY_FOLLOWER_THRESHOLD=10000`.
  - Tests: `fanout-consumer.spec.ts` (+8: at-threshold → celebrity set
    only, one-below → normal fan-out, celebrity write failure swallowed,
    author lookup failure swallowed, 4 invalid-threshold cases),
    `feed.service.spec.ts` (+6: threshold filter, interleaved merge order,
    `offset + limit` read window and paging of the merged list, dedupe,
    celebrity read failure → 500, followee-lookup error propagates
    untouched), `users.service.spec.ts` (+2), `redis.service.spec.ts` (+1)
    — 126 tests passing (was 109), `tsc --noEmit`, `oxlint` and
    `nest build` clean.
- **Verified live** (built app on port 3001 with
  `CELEBRITY_FOLLOWER_THRESHOLD=3` inline, `.env` not touched): a celebrity
  with 3 followers and a normal author, both followed by one reader, two
  posts each, interleaved. The celebrity's posts were only in
  `celebrity_posts:{id}` (a celebrity-only follower had no `feed:` key at
  all) and the consumer logged the skip line; the normal author's posts
  were fanned out (`1/1 followers`). `GET /feed` for the reader returned
  `c2 n2 c1 n1`; `limit=2&offset=1` → `n2 c1`; `offset=3` → `n1`; the
  celebrity-only follower got `c2 c1`; a user following nobody got `[]`.
  With Redis stopped, `GET /feed` returned 500 in ~3ms on both the merge
  path and the plain path; after Redis restarted (no app restart) the
  merged feed came back correctly.
- **Deviations from spec:** None in scope. Interpretations, flagged in the
  plan and approved:
  1. **Per-celebrity read size** is `offset + limit`, not a fixed "top 5":
     a fixed 5 would cap a celebrity-only follower's whole feed at 5 posts
     and break paging. Cost grows with `offset`, which has no maximum in
     `GetFeedDto` — flagged, not fixed.
  2. **New `UsersService.findIdsWithMinFollowers`**: the spec says to filter
     "via `UsersService`", which only had `findById`.
  3. **New `RedisService.zRevRangeWithScores`**: merging by timestamp needs
     the scores; `zRevRange` returns ids only.
  4. A celebrity-set read failure is a 500, same as spec 06's feed read
     failure — no partial feed.
- **Notes:** Neither `celebrity_posts:*` nor `feed:*` is trimmed; trimming
  would be new scope. With Postgres down, the followee/celebrity lookups
  surface as 503 via the existing `PrismaExceptionFilter`; inside the
  consumer that filter doesn't apply (HTTP only), so those errors reach the
  consumer's own catch. **Action needed from the human:** add
  `CELEBRITY_FOLLOWER_THRESHOLD` to your local `.env` — it is read with
  `getOrThrow`, so the app won't boot without it.

#### Part 2 — shared retry / DLQ / idempotency handler

- **Status:** Done
- **What was built:**
  - `src/kafka/resilient-processor.ts` (new): `ResilientProcessor`, exported
    from `KafkaModule`, with
    `processWithResilience(message, handlerFn, { consumerName, dlqTopic, idempotencyId })`.
    Per message: parse → `GET processed:{consumerName}:{id}` (present →
    skip, logged `Skipping {id}: already processed`) → up to 4 attempts
    (backoff 500ms, 1s, 2s; each failure logged as a warning) → on success
    `SET processed:{consumerName}:{id} 1 EX 86400`, only after the handler
    succeeds. After the last retry fails, it publishes to the consumer's
    DLQ topic a record with `originalPayload`, `errorMessage`, `failedAt`,
    `retryCount`, `consumerName`, `sourceTopic`, `sourcePartition`,
    `sourceOffset`, and sets no idempotency key, so a manual replay is
    processed normally. It resolves so the offset is committed; if the DLQ
    publish itself fails it rethrows, so the offset is not committed and
    kafkajs redelivers the message.
  - Idempotency check fails open: a Redis error on the `GET` logs a warning
    and processes anyway; a Redis error on the post-success `SET` logs a
    warning and still counts the message as done.
  - DLQ publishing goes through the existing `KafkaService.publish()`,
    which only uses the producer-side client (`retries: 0`). The consumer's
    client is never used for it — no conflict with the spec 04/05 client
    split.
  - `KafkaModule` imports `RedisModule` (approved in the plan: an infra
    module depending on another, as the spec places the handler in `kafka`).
  - `KafkaService.subscribe` now hands each consumer a raw
    `ConsumedMessage` (`topic`, `partition`, `offset`, `value` string or
    `null`) instead of a parsed payload; parsing moved into the handler.
  - `FanoutConsumer`: wired through `processWithResilience` as
    `feed-fanout` → `post.created.dlq`. Failures now throw instead of being
    logged and dropped: author lookup, follower lookup, the celebrity
    `zAdd`, and an incomplete fan-out (every follower write is still
    attempted and failures logged individually, then the message throws
    `Fan-out of post {postId} incomplete: {n}/{total} writes failed` so the
    whole message is retried — safe, since re-adding a sorted-set member
    changes nothing).
  - `SearchService`: wired as `search-indexer` → `post.created.search.dlq`.
    Its catch-and-log is removed; lookup and Elasticsearch failures throw.
  - `RedisService`: new generic `get` and `setWithExpiry` (`SET ... EX`).
  - Tests: new `resilient-processor.spec.ts` (14: key checked before and
    set after the handler with 24h TTL, skip + log, fail-open on `GET`,
    `SET` failure doesn't fail the message, retry stops on success, exact
    500/1000/2000ms backoff across 4 attempts, DLQ record shape, no key on
    DLQ, DLQ publish failure rejects, 4 malformed-message cases);
    `kafka.service.spec.ts` (raw forwarding, `null` value, handler error
    propagates); `fanout-consumer.spec.ts` and `search.service.spec.ts`
    (wiring/options, "swallows" tests became "throws" tests);
    `redis.service.spec.ts` (+1) — 144 tests passing (was 126), `tsc
    --noEmit`, `oxlint`, `nest build` clean.
- **Verified live** (built app on port 3001, the human's watch instance
  stopped first; exactly one member in each consumer group, checked on the
  broker; `.env` not touched). All 7 checks passed:
  1. A normal post: fanned out, and both `processed:feed-fanout:{id}` and
     `processed:search-indexer:{id}` set with TTL 86396.
  2. Republishing that exact message with `kafka-console-producer`: both
     consumers logged `Skipping {id}: already processed`; the follower's
     `ZCARD` stayed 1.
  3. A `post.created` for a non-existent post/author: both consumers
     logged attempts 1–3 with 500/1000/2000ms backoff, then `failed after 3
     retries; routing to DLQ`; one record in each DLQ topic with
     `retryCount: 3` and the not-found message; no idempotency key for
     either consumer.
  4. A non-JSON message: both consumers logged `Malformed message ...
     invalid JSON` and published it to their DLQ with `retryCount: 0` and
     the raw string as `originalPayload`, without retries.
  5. A post created right afterwards was fanned out and indexed normally —
     neither consumer was stuck.
  6. Redis stopped, then a post: both consumers logged the fail-open
     warning; fan-out failed 4 times and went to `post.created.dlq`; search
     still indexed it and warned that it couldn't set its key. After Redis
     restarted, the post was absent from the follower's feed and had no
     fan-out key.
  7. Republishing that DLQ record's `originalPayload` to `post.created`:
     fanned out (`1/1 followers`), now in the follower's feed, fan-out key
     set (TTL 86395). Search reindexed it too, since its key had never been
     set during the outage — a harmless overwrite of the same document.
  Not testable live: a failing DLQ publish (needs the producer down while
  the consumer works) — covered by unit tests only.
- **Deviations from spec:** None in scope. Approved by the human:
  1. **Options-object signature** instead of the spec's
     `processWithResilience(message, handlerFn, consumerName)`: the `kafka`
     module can't know the id is `postId`, so callers pass
     `idempotencyId`, plus their `dlqTopic`.
  2. **Malformed messages** (invalid JSON, `null` value, non-object
     payload, no `postId`) go straight to the DLQ with `retryCount: 0` —
     retrying can't fix them, and the spec's retry rule is about processing
     errors.
  3. **Removed** the old `fanout-consumer.spec.ts` test "reprocessing sends
     the same write twice": duplicate handling now belongs to the shared
     handler and is tested there.
- **Bug found and fixed (poison pill):** `KafkaService.subscribe` used to
  `JSON.parse` each message inside kafkajs's `eachMessage`, before any
  handler. A non-JSON message on `post.created` threw there, so its offset
  was never committed: kafkajs retried it, crashed and restarted the
  consumer, and redelivered the same message indefinitely, blocking every
  message behind it. Parsing now happens inside `processWithResilience`,
  and such a message goes to the DLQ (check 4 above).
- **Known limitation (accepted for MVP):** during a prolonged Redis
  outage, every fan-out message fails its 4 attempts within ~3.5s and goes
  to `post.created.dlq` (check 6), so all of them need a manual replay once
  Redis is back. This replaces the offline-queue replay spec 06 switched
  off. Replay is not automated (spec 09 out of scope).
- **Notes:** If a DLQ publish fails, kafkajs's own consumer retry re-runs
  the whole handler (so the 4 attempts can repeat) before it crashes and
  restarts the consumer from the last committed offset — the message is
  redelivered, never lost. With Elasticsearch's 5s `requestTimeout` and
  `maxRetries: 0` (spec 07), a hung Elasticsearch makes one search message
  take up to ~23.5s (4 × 5s + 3.5s of backoff), under kafkajs's default
  30s session timeout; Part 3 adds a heartbeat between messages.

#### Part 3 — `eachBatch` + concurrency cap + lag monitoring

- **Status:** Done
- **What was built:**
  - `KafkaService.subscribe` runs both consumers with `eachBatch` and
    `eachBatchAutoResolve: false`. Each message in the batch is handled in
    order: stop if `!isRunning() || isStale()`, hand the raw
    `ConsumedMessage` plus `{ heartbeat }` to the consumer, then
    `resolveOffset(message.offset)` and `heartbeat()`. A message that
    throws (only possible when its DLQ publish fails) stops the batch;
    kafkajs then commits the offsets resolved so far and redelivers from
    the failed message.
  - `ResilientProcessor.processWithResilience` takes an optional
    `heartbeat`, called after each backoff sleep and before the next
    attempt. A failed heartbeat is logged as a warning
    (`Heartbeat while retrying {id} failed`) and the retries continue;
    if the session was really lost, the `isStale()`/rebalance path
    handles it.
  - `src/feed/map-with-concurrency.ts` (new):
    `mapSettledWithConcurrency(items, limit, fn)` — a small worker pool
    with `Promise.allSettled`-style results, rather than a dependency such
    as `p-limit`. `FanoutConsumer` runs its per-follower `zAdd`s through
    it with `FEED_FANOUT_CONCURRENCY`; every write is still attempted, and
    any failure throws the whole message into retry as in Part 2. The log
    line now reads `... to n/total followers (at most N writes in flight)`.
  - `SearchService` reads and validates `SEARCH_INDEXER_CONCURRENCY` and
    logs it at startup, but each message is a single index call, so it
    has no effect today: search indexing is sequential, as the spec says.
  - `src/kafka/consumer-lag-monitor.ts` (new): `ConsumerLagMonitor`, built
    in `KafkaService`'s constructor from `consumerClient.admin()` — the
    consumer-side client with kafkajs's default retry, not the producer's
    `retries: 0` client. `subscribe` registers each group/topic. Lag =
    topic high watermark − the group's committed offset, summed over
    partitions (a never-committed partition, `-1`, counts as offset 0).
    Above `CONSUMER_LAG_WARNING_THRESHOLD` it logs
    `Consumer group {g} is {lag} messages behind on {topic} (warning threshold N)`;
    below it, nothing. Started in `onModuleInit` without awaiting, so it
    never blocks bootstrap; any failure (including Kafka being down) is
    caught, logged as `Consumer lag check failed; retrying in 30s: ...`,
    and the admin client is disconnected so the next check reconnects.
    Stopped first in `onModuleDestroy`.
  - `src/feed/celebrity-threshold.ts`: its positive-integer check was
    extracted into an exported `readPositiveIntConfig(configService, name)`
    so `FanoutConsumer` can validate `FEED_FANOUT_CONCURRENCY` with the
    same reader. `readCelebrityFollowerThreshold` calls it; behavior and
    error message are unchanged.
  - `.env.example`: `FEED_FANOUT_CONCURRENCY=10`,
    `SEARCH_INDEXER_CONCURRENCY=10`, `CONSUMER_LAG_WARNING_THRESHOLD=100`.
  - Tests: new `map-with-concurrency.spec.ts` (cap respected with the next
    call started as a slot frees, outcomes in input order incl.
    rejections, fewer items than the limit, empty input, invalid limit)
    and `consumer-lag-monitor.spec.ts` (lag math, summed across
    partitions, never-committed partition = 0; first check after the
    initial delay then every interval, warning only above the threshold;
    every watched group checked; admin connected once; Kafka down → warns,
    never throws, reconnects next time; never overlaps; `stop()`);
    `kafka.service.spec.ts` (`eachBatch` order, raw forwarding,
    resolve-then-heartbeat, stops when not running or stale, partial
    resolve on error, admin client from the consumer client, lag-monitor
    wiring); `resilient-processor.spec.ts` (+3: heartbeat before each
    retry after its backoff, none when the first attempt succeeds, a
    failed heartbeat doesn't stop the retries); `fanout-consumer.spec.ts`
    (peak in-flight writes = 3 of 20 followers, heartbeat passthrough,
    invalid concurrency); `search.service.spec.ts` (heartbeat passthrough,
    invalid concurrency) — 180 tests passing (was 144), `tsc --noEmit`,
    `oxlint` and `nest build` clean.
- **Verified live** (built app on port 3001 with
  `FEED_FANOUT_CONCURRENCY=3 CONSUMER_LAG_WARNING_THRESHOLD=5
  RATE_LIMIT_POSTS_MAX=100` inline, `.env` not touched; one member per
  consumer group). All four checks passed:
  - **A — Part 2's 7 checks under `eachBatch`:** all 7 passed (keys + TTL,
    duplicate skipped, 3 retries at 500/1000/2000ms → both DLQs with
    `retryCount: 3`, non-JSON → both DLQs with `retryCount: 0`, next post
    unaffected, Redis-down fan-out → DLQ while search indexed, replay of
    the DLQ payload fanned out). The first replay attempt in check 7 was a
    test-script error (pretty-printed JSON sent as 5 console-producer
    lines, each correctly dead-lettered as malformed); re-sent as one line,
    it passed.
  - **B — concurrency cap:** an author with 30 followers; the post's
    fan-out was reset and its event republished while Redis writes were
    paused (`CLIENT PAUSE 10000 WRITE`; 10s rather than the planned 3s
    because the console producer takes 1–3s to start). With cap 3, the
    app's connection had 1 `ZADD` held by Redis and exactly 250 bytes
    (2 more `ZADD`s) queued behind it; after the pause, `MONITOR` showed
    the 30 `ZADD`s in groups of 3 (~0.01ms apart inside a group,
    0.4–6ms between groups). Control with cap 30: 1 held + 3625 bytes
    (29) queued, then one burst of 30. Both runs wrote 30/30 feeds.
  - **C — lag warning and DLQ under a stalled consumer:**
    `docker compose pause elasticsearch`, then 10 posts. The first lag
    check warned `search-indexer-consumer is 10 messages behind`, then
    `9` on each check until the batch finished; no warning for
    `feed-fanout-consumer`, which fanned out all 10 at lag 0. Search
    messages went through one at a time, each taking ~23.5s (4 × 5s
    timeouts + 3.5s backoff) before going to `post.created.search.dlq`.
    Group snapshots 45s apart and at the end: `Stable`, same member id,
    no rebalance. All 10 posts were dead-lettered (`post.created` offsets
    109–118, `retryCount: 3`, `Request timed out`), exactly the 10 created;
    none in `post.created.dlq`. After `unpause`, no warning on the next
    three checks. Before replay `GET /search?q=lagcheck` found 0 of the 10;
    after republishing the 10 `originalPayload`s to `post.created`, search
    indexed all 10 (keys set) and fan-out skipped all 10 as already
    processed (feed `ZCARD` stayed 10); `GET /search` found 10 of 10.
    The lag drop to 0 came from the backlog draining into the DLQ (it
    finished before the unpause), not from Elasticsearch coming back.
  - **D — Kafka down:** Kafka stopped for 45s with the app running. One
    `Consumer lag check failed; retrying in 30s: Connection error` warning;
    the app process stayed up; kafkajs crashed and restarted both
    consumers on its own backoff. After Kafka returned, both groups
    rejoined, lag checks ran silently (a failure always logs), and a new
    post was fanned out and indexed with lag 0.
- **Deviations from spec / interpretations:**
  1. **Offsets are resolved per message, committed per batch.** The spec
     wording is "the batch's offset is committed only after every message
     in it has been processed or routed to the DLQ" (Part 3), and "after
     the DLQ publish succeeds, the original message's offset is committed"
     (Part 2). Interpretation: `resolveOffset` after each message, with
     kafkajs's default auto-commit (no interval or threshold), which
     commits at the end of the batch, when `eachBatch` throws, on a
     rebalance, and on shutdown. So a DLQ-publish failure or a rebalance
     mid-batch keeps the progress made so far; only a hard crash
     mid-batch redelivers already-processed messages, which the Part 2
     idempotency keys skip. Seen in C: lag stayed at 9 while the 9-message
     batch was in progress, then dropped to 0 at once.
  2. **Heartbeat between retry attempts**, not only between messages: one
     message can take ~23.5s (see Part 2 notes), close to the 30s session
     timeout, so the retry loop heartbeats after each backoff.
  3. **Lag check interval:** first check 10s after startup, then every
     30s, as constants in `consumer-lag-monitor.ts`
     (`LAG_CHECK_INITIAL_DELAY_MS`, `LAG_CHECK_INTERVAL_MS`), not env
     vars. Checks are chained with `setTimeout`, so they never overlap.
  4. **`SEARCH_INDEXER_CONCURRENCY`** is read and validated for
     consistency with the spec, but has no effect (one index call per
     message).
- **Known technical debt (to resolve in MVP item 9, cleanup):** the
  positive-integer env parsing exists in 4 copies:
  `rate-limit.guard.ts` (spec 08), `celebrity-threshold.ts`'s
  `readPositiveIntConfig` (now also used for `FEED_FANOUT_CONCURRENCY`),
  `search.service.ts` (inline, `SEARCH_INDEXER_CONCURRENCY`) and
  `kafka.service.ts` (`CONSUMER_LAG_WARNING_THRESHOLD`). They should
  become one shared helper (and `readPositiveIntConfig` shouldn't live in
  a file named for the celebrity threshold). Not refactored now, by
  decision.
- **Notes:** The lag check measures a consumer falling behind while
  running (as in C); a backlog built while the app is stopped is only
  warned about if it's still there 10s after startup. Lag is
  high watermark − committed offset, so it includes the batch in
  progress (see interpretation 1). During a long Elasticsearch outage the
  search consumer drains its backlog into the DLQ at ~23.5s per message,
  and the posts need a manual replay afterwards, as for Redis in Part 2.
- **Known limitation (accepted for MVP):** consumer lag can read 0 while
  every message is being dead-lettered. Seen in check C: the search
  backlog drained into `post.created.search.dlq` and lag dropped to 0
  before Elasticsearch had recovered. Lag measures whether a consumer
  keeps up, not whether it succeeds, so it alone doesn't signal failure;
  growth of the DLQ topics does. DLQ alerting stays out of scope.

#### Part 4 — atomic rate-limiter window

- **Status:** Done
- **What was built:**
  - `RedisService.incrWithExpiry(key, seconds)` (new, generic, no
    rate-limit logic): a Lua script that `INCR`s `KEYS[1]` and, when the
    result is 1, `EXPIRE`s it for `ARGV[1]` seconds, returning the count.
    Registered in the constructor with ioredis's
    `defineCommand('incrWithExpiry', { numberOfKeys: 1, lua })`. ioredis
    sends `EVAL` the first time on a connection, then `EVALSHA`, and falls
    back to `EVAL` if Redis replies `NOSCRIPT` (e.g. after a Redis restart
    empties the script cache). Redis runs a script atomically, so the two
    commands can't be split.
  - The `incr` and `expire` wrappers are removed (the guard was their only
    caller); `ttl` stays for the 429 message.
  - `RateLimitGuard.checkAndIncrement` calls
    `incrWithExpiry(key, windowSeconds)` instead of `incr` + conditional
    `expire`. Still a fixed-window counter; fail-open on any Redis error,
    the `TTL` read on the rejection path and the 429 message are
    unchanged.
  - Tests: `redis.service.spec.ts` (script registered as a one-key command
    that `INCR`s and `EXPIRE`s only when the count is 1; one call with key
    and window returning the count; rejects when Redis is unreachable;
    `ttl` delegation; the old `incr`/`expire` test removed);
    `rate-limit.guard.spec.ts` (mocks switched to `incrWithExpiry`; asserts
    one call carrying the window, including the configured 30s window) —
    183 tests passing (was 180), `tsc --noEmit`, `oxlint` and `nest build`
    clean.
- **Verified live** (built app on port 3001 with `RATE_LIMIT_POSTS_MAX=3
  RATE_LIMIT_POSTS_WINDOW_SECONDS=20` inline, `.env` not touched; no
  `ratelimit:posts:*` keys and an empty script cache beforehand). All 4
  checks passed:
  1. First post by a new user → 201; `GET` = 1, `TTL` = 20. `MONITOR`
     showed one `eval` from the app with `INCR` and `EXPIRE ... 20` run
     inside it (`[lua]`); later requests were `evalsha` with only `INCR`
     inside, and the first request of the next window `INCR` + `EXPIRE`.
  2. Posts 2 and 3 → 201 (count 3); post 4 → 429 `Rate limit exceeded:
     at most 3 posts per 20 seconds. Try again in 19 seconds.`, still 3
     posts for that user in Postgres. After the window the key was gone and
     the next post → 201 with count 1, TTL 20.
  3. Redis stopped: `POST /posts` → 201 in 4ms with the
     `Rate limit check failed for user ...; allowing request through`
     warning. After Redis restarted (script cache empty), a new user's post
     → 201 and its key had TTL 20.
  4. `TTL` on every `ratelimit:posts:*` key after the run: 20 and 17, none
     `-1`.
- **Deviations from spec:** None. The spec says "via `EVAL`";
  `defineCommand` uses `EVAL` first and `EVALSHA` after, with the same
  script and atomicity (approach approved by the human).
- **Notes:** The script sets the expiry only when the count is 1, exactly
  as specified, so it doesn't repair a key left without a TTL by the old
  two-command code. None existed when this was verified (no
  `ratelimit:posts:*` keys at all); any such key would need a manual
  `DEL`. Prettier reports these 4 files (and 35 across `src/`) as
  unformatted; that predates this change (the same files fail at the
  previous commit) and was left alone.
- **Spec 09 complete:** `architecture-context.md` updated once, here: the
  Redis key structure lists `feed:{userId}`, `celebrity_posts:{authorId}`,
  `ratelimit:posts:{authorId}` and `processed:{consumerName}:{postId}`, and
  the two DLQ topics are listed next to the Kafka event contract.

### 10 - readme-and-cleanup

- **Status:** Done — five parts, each implemented, verified and committed
  separately, in order (1: cleanup; 2: Swagger API docs; 3: E2E smoke
  tests; 4: README + architecture diagram; 5: repository hygiene, human
  checklist). One entry per part below.

#### Part 1 — cleanup

- **Status:** Done — committed in two parts: the shared-helper refactor,
  then the formatting pass on its own.
- **What was built (refactor):**
  - `src/shared/config/read-positive-int-config.ts` (new):
    `readPositiveIntConfig(configService, name)`, the former
    `celebrity-threshold.ts` function moved as-is. Replaces all 4 copies
    from the spec 09 Part 3 tech-debt note: `RateLimitGuard`
    (`RATE_LIMIT_POSTS_MAX`, `RATE_LIMIT_POSTS_WINDOW_SECONDS`),
    `celebrity-threshold.ts` (`CELEBRITY_FOLLOWER_THRESHOLD`) and
    `FanoutConsumer` (`FEED_FANOUT_CONCURRENCY`), `SearchService`
    (`SEARCH_INDEXER_CONCURRENCY`) and `KafkaService`
    (`CONSUMER_LAG_WARNING_THRESHOLD`). Same `getOrThrow` read, same
    `{name} must be a positive integer, got "{value}"` error, same
    refusal to boot; each call site reads its variables in the same order
    as before.
  - `src/feed/map-with-concurrency.ts` and its spec moved unchanged to
    `src/shared/`.
  - `celebrity-threshold.ts` keeps only `readCelebrityFollowerThreshold`
    and `celebrityPostsKey`.
  - `code-standards.md` "General principles" gained the `src/shared/` rule.
  - No test changes: the existing invalid-config tests at each call site
    (rate-limit guard, fan-out consumer, search service, kafka service)
    already pin the error message through the shared function.
- **What was done (formatting pass):** `prettier --write "src/**/*.ts"`
  with the existing `.prettierrc` (`singleQuote`, `trailingComma: all`,
  Prettier's default 80-column width): 36 files reformatted (1286
  insertions, 402 deletions — mostly lines that had been written to ~120
  columns, now wrapped at 80). `prettier --check` now passes for `src/`.
  Checked to be formatting-only: every changed file's TypeScript AST,
  compared against the previous commit with positions, comments,
  trailing commas, redundant parentheses and string-quote style ignored,
  is identical (36 of 36). 183 tests passing, `tsc --noEmit`, `oxlint` and
  `nest build` clean.
- **Deviations from spec:** The spec says to run Prettier across `src/`
  and `test/`; there is no `test/` directory yet, so only `src/` was
  formatted (approved by the human). The E2E files added in Part 3 are to
  be written Prettier-clean.

#### Part 2 — API docs (Swagger)

- **Status:** Done
- **What was built:**
  - `@nestjs/swagger@^12.1.3` added (approved in the spec; its peers are
    `@nestjs/common`/`@nestjs/core` ^12, and `@fastify/static` is an
    optional peer, not installed). `main.ts` builds the document with
    `DocumentBuilder` and serves Swagger UI at `GET /docs` (and the
    OpenAPI JSON at `GET /docs-json`, which `SwaggerModule.setup` adds).
  - Request DTOs: `@ApiProperty`/`@ApiPropertyOptional` added with
    descriptions, examples, formats and the same bounds the validators
    enforce (`limit` 1–50 default 20, `offset` ≥ 0 default 0, `content`
    ≤ 500). Query DTOs are expanded into query params by Swagger, so no
    `@ApiQuery` is needed. Additions only: the 5 DTO diffs add 59 lines
    and remove none, and no validation or transform decorator was added.
  - Response shapes: documentation-only `*ResponseDto` classes next to
    each module's DTOs (`UserResponseDto`, `FollowResponseDto`,
    `FollowersResponseDto`, `PostResponseDto`, `FeedItemResponseDto`,
    `SearchResultResponseDto`), used by
    `@ApiOkResponse`/`@ApiCreatedResponse`. Each controller method's return
    type is annotated with its `*ResponseDto` (type-only; services and
    returned values are unchanged), so `tsc` fails if the code's response
    shape and the documented one drift apart. Checked by renaming
    `FeedItemResponseDto.postId` to `id`: `tsc` failed at
    `feed.controller.ts` (then restored). The check is one-directional: a
    field removed, renamed or retyped in the code (or added only to the
    docs) fails, but a new field added only to the code does not.
    `UserResponseDto`/`PostResponseDto` declare `createdAt` as `Date` (the
    Prisma type) with an explicit `type: 'string', format: 'date-time'`,
    so the documented schema stays the JSON ISO string.
  - `src/shared/swagger/api-error-response.ts` (new): `ApiErrorResponse`
    (status, description, named examples, a shared error-body schema),
    `errorBody()` and `ApiPostgresUnavailableResponse()` (the 503).
  - Each controller method has `@ApiOperation` plus `@ApiParam` for path
    ids, and its error responses, checked against the code:
    | Endpoint | Errors |
    |---|---|
    | `POST /users` | 400 (validation; duplicate username), 503 |
    | `GET /users/:id` | 404, 503 |
    | `POST /follows` | 400 (validation; self-follow; duplicate), 404 (either user), 503 |
    | `GET /users/:id/followers` | 404, 503 |
    | `POST /posts` | 400, 404 (author), 429, 503 |
    | `GET /posts/:id` | 404, 503 |
    | `GET /feed` | 400, 404, 500 (Redis), 503 |
    | `GET /search` | 400, 500 (Elasticsearch) |
    `GET /search` has no 503: it only queries Elasticsearch. The 429 body
    is `{ statusCode, message }` with no `error` field (the guard throws a
    plain `HttpException`); this is documented as such. `:id` path params
    aren't validated: ids are `text` columns, so a malformed id is a 404.
  - 183 tests passing (unchanged), `tsc --noEmit`, `oxlint`, `nest build`
    and `prettier --check` on `src/` clean.
- **Verified live** (built app on port 3001 with
  `RATE_LIMIT_POSTS_MAX=2 RATE_LIMIT_POSTS_WINDOW_SECONDS=30` inline,
  `.env` not touched): `GET /docs` → 200; `/docs-json` lists all 8
  endpoints with the status codes above. No browser was available, so
  "Try it out" was reproduced by a script that sends the request Swagger
  UI pre-fills from the documented example (username made unique, real
  ids swapped in) and compares the real body with the documented schema
  (same keys, matching types, nothing extra): all 8 success responses
  match, including `POST /users`, `POST /posts` and `GET /feed`. Every
  documented error example was then compared with a real response (same
  keys in the same order, same `statusCode`/`error`, same message, or the
  same validation messages): 16 cases for 400/404/429; `GET /feed` → 500
  with Redis stopped; `GET /search` → 500 with Elasticsearch stopped;
  all 7 Postgres endpoints → 503 with Postgres stopped. One documented
  example was wrong on the first run and fixed: a blank `q` returns only
  `q should not be empty` (it is still a string), not also `q must be a
  string`. The 429 case also confirmed no post was created (A's feed held
  exactly B's 2 allowed posts).
- **Deviations from spec:** None. Choices approved by the human: the
  shared error helper lives in `src/shared/swagger/` (a pure, stateless
  helper per the Part 1 rule); response shapes are separate
  documentation-only classes rather than turning `FeedItem`/`SearchResult`
  into classes, so no service code changed; the return-type annotations
  above keep them in sync.
- **Notes:** `swagger-ui-dist` depends on `@scarf/scarf`, an install-time
  analytics package; npm's `allow-scripts` blocked its postinstall, so it
  never ran. `package.json` also sets `"scarfSettings": { "enabled": false }`
  to opt out explicitly. During live verification the agent launched
  Docker Desktop itself instead of asking; the human has since added the
  "Host applications" hard rule to `ai-workflow-rules.md`. The Compose
  stack was left running afterwards.

#### Part 3 — E2E smoke tests

- **Status:** Done
- **What was built:**
  - `test/app.e2e-spec.ts` (new): boots the real `AppModule` in-process
    with `Test.createTestingModule` against the running Docker Compose
    stack and drives it over HTTP with `supertest` (already a dev
    dependency). The 4 flows run in order on one app instance:
    1. Users A and B are created, A follows B; `GET /users/:id` shows B's
       `followerCount` as 1 and `GET /users/:id/followers` returns
       `{ followerCount: 1, followerIds: [A] }`.
    2. B posts; `GET /feed?userId=A` is polled until the post appears.
    3. `GET /search?q=` with a distinctive word from the post's content
       (`quokka{runId}`) is polled until the post appears.
    4. A fresh author posts `RATE_LIMIT_POSTS_MAX` (3) times → 201 each;
       the next → 429 with the limit in the message; the author's post
       count in Postgres (via the app's `PrismaService`) is exactly 3.
  - Unique data per run: usernames and content carry a `runId` (base-36
    timestamp + random suffix), so no database reset is needed.
  - Polling: `pollUntil` re-reads every 250ms for up to 10s; no fixed
    sleeps.
  - Rate limit: `RATE_LIMIT_POSTS_MAX=3` and
    `RATE_LIMIT_POSTS_WINDOW_SECONDS=60` are set on `process.env` in
    `beforeAll`, before the app is created (real env vars take precedence
    over `.env` in `@nestjs/config`), and restored in `afterAll`. `.env`
    not touched.
  - Teardown: `afterAll` calls `app.close()`, which runs every
    `onModuleDestroy`; after each run both `feed-fanout-consumer` and
    `search-indexer-consumer` had no active members on the broker.
  - `src/app-setup.ts` (new): `configureApp(app)` registers the global
    `ValidationPipe` (same options); `main.ts` and the E2E setup both call
    it, so the suite tests the real validation rather than a copy.
    No runtime change.
  - `vitest.config.e2e.ts` (already wired to `npm run test:e2e`): include
    narrowed to `test/**/*.e2e-spec.ts`; `fileParallelism: false`,
    `testTimeout` 20s, `hookTimeout` 60s. `npm test` stays unit-only (15
    files, 183 tests; the unit config matches `*.spec.ts`, which
    `*.e2e-spec.ts` doesn't).
  - `code-standards.md`: the outdated "No end-to-end test suite required
    for MVP" line is replaced with the E2E rules; tests living next to
    their file is now stated as the unit-test rule, with `test/` as the
    E2E exception.
  - Prettier-clean (`src/`, `test/`, `vitest.config.e2e.ts`), `tsc
    --noEmit`, `oxlint` and `nest build` clean (`test/` is excluded from
    the build by `tsconfig.build.json`).
- **Verified** (no other app instance running; both consumer groups had
  no members before the first run): two consecutive runs of
  `npm run test:e2e`, both 4/4 passing — run 1 in 9.3s, run 2 in 4.1s
  (with `--reporter=verbose --silent=false` for timings: flow 1 80ms,
  flow 2 3.1s, flow 3 37ms, flow 4 34ms). Flow 2's time is mostly the two
  consumers joining their groups (~3s after boot, the broker's initial
  rebalance delay) before the post is consumed.
- **Deviations from spec:** None. Approved by the human: Vitest rather
  than Jest for the E2E config (the project's test runner; the
  `test:e2e` script and config already existed). Choice flagged:
  `configureApp` extracted from `main.ts` rather than duplicating the
  `ValidationPipe` line in the test.
- **Notes:** The feed step depends on the consumers joining their groups
  within the 10s poll. After a clean shutdown that takes ~3s; if a
  previous member was killed without leaving (e.g. a dev server stopped
  with `kill -9`), the broker waits out its 30s session timeout first and
  flow 2 can time out — rerun once the old member has expired. Nest's
  testing module logs only errors, so the app's own `Logger` lines don't
  appear in the E2E output; kafkajs's console lines do.

#### Part 4 — README + architecture diagram

- **Status:** Done
- **What was built:** `README.md` rewritten from scratch (it was still the
  Nest starter), with the spec's 8 sections in order:
  1. What this is, and what makes fan-out hard.
  2. Architecture: a Mermaid `flowchart LR` (plain syntax: quoted labels,
     subgraphs, `<br/>` line breaks) showing the write path (API →
     Postgres → Kafka), both consumers (fan-out → Redis, indexer →
     Elasticsearch, each reading Postgres), both DLQ topics, and both read
     paths (feed: Redis + Postgres; search: Elasticsearch). A short
     walkthrough follows.
  3. The 7 design decisions, each describing the built behavior,
     including where the tracker records a deviation from a spec:
     - producer retries (client `retries: 0`, producer `retries: 1`) and
       the separate consumer client (spec 04 fixes)
     - the `offset + limit` per-celebrity read window (spec 09 Part 1)
     - malformed messages going straight to the DLQ (spec 09 Part 2)
     - per-message offset resolution with per-batch commits (Part 3)
     - `SEARCH_INDEXER_CONCURRENCY` having no effect (Part 3)
     - a Lua script via `defineCommand` for the rate limiter (Part 4)
     - the limiter counting an unknown `authorId` before the 404 (spec 08)
  4. Running it locally.
  5. Testing, including the flakiness note.
  6. Known limitations, the spec's list.
  7. Future scope, from `project-overview.md`.
  8. Development approach, pointing to `context/` and the feature specs.

  Prettier-clean; no personal details or job-search wording (checked by
  search).
- **Verified:**
  - **Mermaid:** the Mermaid CLI (`mmdc`) is not installed, and installing
    it falls under the external-tool rule, so the diagram is **not
    machine-validated**. It uses only basic flowchart syntax; confirm it
    renders on GitHub (Part 5 checklist).
  - **Facts:** claims were checked against the code, the `engines` fields
    and the broker:
    - Node ≥ 22.12, from `@elastic/elasticsearch` (≥ 22) and Prisma
      (`^22.12 || >=24`)
    - topics are auto-created by the broker, 1 partition each, with no
      `createTopics` in the code
    - log lines and constants as quoted
    - unit-test coverage reworded after finding that `PrismaService` and
      the controllers have no specs
  - **Running it locally**, followed step by step from a fresh `git clone`
    of HEAD in the scratchpad (removed afterwards):
    - Step 1 (`npm install`) worked.
    - **Step 2 substituted:** no `.env` was created; the `.env.example`
      values were passed as inline env vars to every later command.
    - **Step 3** (`docker compose up -d`) was run from the repo, not the
      clone. Compose names the project after the directory, so the clone
      would have tried to start a second stack on the same ports. The
      stack was already up; all four containers stayed `Running`,
      unchanged. In the clone, `docker compose config` without the env
      vars warned that `POSTGRES_USER`, `POSTGRES_PASSWORD`,
      `KAFKA_LISTENERS` and others were unset, which is why `.env` must
      come first.
    - Step 4 (`npx prisma generate`) is required: `src/generated/` did not
      exist in the clone.
    - Step 5 (`npx prisma migrate deploy`) ran but reported "No pending
      migrations", since this database is already migrated. Applying them
      to an empty database was not exercised; it would need a reset of the
      dev data.
    - Step 6 (`npm run start:dev`) compiled with 0 errors. Postgres, Kafka,
      Redis and Elasticsearch all logged `Connected to ...`, and both
      consumers subscribed. `GET /docs` → 200 with 8 paths in
      `/docs-json`.
    - The README's "Try it" sequence (usernames given a run suffix, since
      `alice`/`bob` may exist in this dev database): users 201, follow 201,
      post 201; the post was in the follower's feed and found by
      `search?q=pipeline`.
- **Deviations from spec:** one, flagged: the spec lists
  `docker compose up -d` before `cp .env.example .env`, but
  `docker-compose.yml` reads its Postgres/Kafka settings from `.env`, so
  the README puts `cp` first and says why. It also adds
  `npx prisma generate`, which the spec's list doesn't mention but a fresh
  clone needs.
- **Bug found and fixed (shutdown hooks never enabled):**
  - **Found while verifying the README:** stopping the dev server with
    Ctrl+C (SIGINT to its process group) left both consumers in their
    groups, not only `kill -9` as the Part 3 note said. Right after
    SIGINT, both groups still had one member each; they emptied only once
    the broker's 30s session timeout expired.
  - **Cause:** `main.ts` never called `app.enableShutdownHooks()`, so on a
    signal Nest exited without running any `onModuleDestroy`. None of the
    existing cleanup ever ran on a normal stop: consumer and producer
    disconnect, lag-monitor stop, Redis and Elasticsearch shutdown. The
    E2E suite was unaffected because it calls `app.close()` directly.
  - **Fix**, approved by the human as a bug fix, not a feature:
    `app.enableShutdownHooks()` in `main.ts`, so SIGINT/SIGTERM run the
    existing `onModuleDestroy` cleanup. No other change.
  - **Verified:** started `npm run start:dev` from the repo, waited for
    both consumers to subscribe (one member in each group), then sent
    SIGINT to its process group. kafkajs logged `[Consumer] Stopped` for
    both groups, the processes exited, and both groups had no active
    members at the first check, 3s after the signal (mostly the time the
    check itself takes), instead of ~30s.
  - **README:** the Testing note now says a normal stop (Ctrl+C or SIGTERM)
    leaves the groups immediately, and the ~30s wait applies only after an
    unclean kill (`kill -9` or a crash).
  - 183 unit tests and the E2E suite (4/4) pass after the fix; `tsc
    --noEmit` and `prettier --check` clean.
- **Approved by the human:** the README's step order
  (`cp .env.example .env` before `docker compose up -d`, plus
  `npx prisma generate`).

#### Part 5 — repository hygiene before going public

- **Status:** Done — the spec's checklist was completed by the human, not
  the agent.

## Deferred decisions log

Tracks decisions explicitly deferred from a context file to a later feature
spec, so nothing gets forgotten:

- Celebrity follower-count threshold + read-time merge mechanism → spec `09`
