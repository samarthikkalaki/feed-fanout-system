# Feature Spec 10 — README, API Docs, E2E Tests & Cleanup

## Goal

Finish MVP item 9: make the repository understandable, runnable and
verifiable by someone who has never seen it. Pay down the technical debt
recorded in progress-tracker.md during specs 01–09. No new product
features in this spec.

Parts are implemented, verified and committed separately, in order:

1. Cleanup (shared config parser, formatting pass)
2. API docs (Swagger)
3. E2E smoke tests
4. README + architecture diagram
5. Repository hygiene before going public (human checklist)

---

## Part 1 — Cleanup

### Shared positive-integer config parser

- The positive-integer config check currently exists in 4 copies
  (rate-limit guard, feed module, search module, kafka module), and one of
  them, `readPositiveIntConfig`, lives in `src/feed/celebrity-threshold.ts`,
  where the file name no longer fits.
- Move it to a single function in `src/shared/config/read-positive-int-config.ts`
  and replace all 4 copies with calls to it. Behavior is unchanged: same
  error message format, same refusal to boot on a missing or invalid value.
- `src/shared/` is a new folder for pure, stateless helpers with no domain
  logic and no external-system clients. It is not a NestJS module. Any
  module, business or infrastructure, may import from it. This is what
  lets the infrastructure modules use the helper without importing from a
  business module.
- `src/feed/map-with-concurrency.ts` is also a generic helper with no feed
  logic; move it to `src/shared/` at the same time.
- Add the `src/shared/` rule to code-standards.md's "General principles".

### Formatting pass

- Run Prettier across `src/` and `test/`.
- Commit this on its own, with no logic changes mixed in, so the history
  stays reviewable.

---

## Part 2 — API docs (Swagger)

- Add `@nestjs/swagger`. This is a new dependency, approved here and named
  in project-overview.md as the API docs choice.
- Serve the docs at `GET /docs`.
- Document every endpoint: `POST /users`, `GET /users/:id`,
  `POST /follows`, `GET /users/:id/followers`, `POST /posts`,
  `GET /posts/:id`, `GET /feed`, `GET /search`.
- Document request bodies and query params from the existing DTOs
  (`@ApiProperty` / `@ApiQuery`), with realistic examples.
- Document each endpoint's real error responses, not just 200/201:
  400 (validation), 404 (not found), 429 (rate limit, on `POST /posts`),
  500 (feed/search when Redis/Elasticsearch is down), and 503 (Postgres
  unreachable).
- Swagger decorators must not change any runtime behavior or validation.

---

## Part 3 — E2E smoke tests

### Scope

A small end-to-end suite that runs against the real stack (Docker Compose
up, app booted against it), proving the main flows work together. Not a
chaos or load suite; the resilience behaviors are already covered by unit
tests and the live checks recorded in progress-tracker.md.

### Flows to cover

1. Create two users; user A follows user B; B's `followerCount` is 1.
2. B creates a post; it appears in A's `GET /feed`.
3. The same post is found via `GET /search?q=` using a distinctive word
   from its content.
4. Over the rate limit, `POST /posts` returns 429 and creates no post.

### Rules

- Fan-out and indexing are asynchronous, so steps 2 and 3 poll with a
  bounded timeout (e.g. up to 10s) instead of fixed sleeps.
- Each run uses unique usernames and content, so tests don't depend on
  existing data and can run repeatedly without a database reset.
- Run via a separate `npm run test:e2e` script; `npm test` stays unit-only.
- The rate-limit test uses low limits passed through the test setup, not
  edits to `.env`.

---

## Part 4 — README + architecture diagram

### README sections

1. **What this is:** a backend-only feed fan-out system (Twitter/Instagram
   style), and what makes fan-out hard in practice.
2. **Architecture:** a Mermaid diagram (rendered by GitHub) showing the
   write path (API → Postgres → Kafka), the two consumers (fan-out →
   Redis, indexer → Elasticsearch), the DLQ topics, and the two read paths
   (feed, search). Followed by a short walkthrough.
3. **Key design decisions:** each with its reasoning, taken from
   architecture-context.md and the specs:
   - Fan-out-on-write vs. fan-out-on-read at a follower threshold
   - Kafka for decoupling, and fail-open when publishing fails
   - Two independent consumer groups
   - Idempotency keys, retries and DLQs shared by both consumers
   - Sequential message processing with a bounded write pool
   - Fixed-window rate limiting with an atomic increment-and-expire
   - Startup resilience: no infrastructure dependency blocks boot
4. **Running it locally:** prerequisites, `docker compose up -d`,
   `cp .env.example .env`, migrations, `npm run start:dev`, and where
   Swagger lives. State plainly that `.env.example` holds local-only Docker
   values, not real secrets, which is why it can be used as-is.
5. **Testing:** unit tests vs. E2E tests and how to run each.
6. **Known limitations:** taken from the progress tracker, stated as
   factual project decisions:
   - A failed Kafka publish is logged, not retried; a transactional outbox
     would close this gap
   - A long Redis outage sends fan-out messages to the DLQ, needing manual
     replay
   - Consumer lag can read 0 while messages are being dead-lettered; DLQ
     growth is the real failure signal
   - Fixed-window rate limiting allows up to 2x the limit across a window
     boundary
   - No authentication, no unfollow, offset (not cursor) pagination, a
     single global celebrity threshold, single-partition topics
7. **Future scope:** from project-overview.md.
8. **Development approach:** built spec-first; point to `context/` and the
   feature specs for the decisions behind the code.

### Rules for README content

- Project content only: no personal details, no job-search or interview
  references, no "say this in an interview" phrasing.
- Every claim matches the code as built. Where the tracker records a
  deviation from a spec, the README describes the built behavior.

---

## Part 5 — Repository hygiene before going public (human checklist)

Done by the human, not the agent:

- `.gitignore` covers `.env`, `src/generated/`, `.claude/` and `.agents/`.
  The Prisma skills under `.claude/skills/` are third-party content that
  can be reinstalled, so they stay out of the repo.
- `git log -p` contains no real secrets. `.env` was never committed.
- The "Current status / next step" sections are removed from every context
  and spec file.
- CLAUDE.md points to `context/feature-spec/`, not `feature-specs/`.
- Read the README once as a stranger would, start to finish.

---

## Out of scope

- CI pipelines, deployment, or a production Docker image for the app
- A metrics/observability dashboard (future scope)
- Load or chaos testing
- Any behavior change to existing endpoints

## Acceptance criteria

- One shared positive-integer config parser in `src/shared/`, used by all
  4 former call sites; all unit tests still pass
- Prettier reports no issues across `src/` and `test/`
- `GET /docs` shows every endpoint with its request shape and real error
  responses
- `npm run test:e2e` passes against a running stack, repeatably
- The README's Mermaid diagram renders on GitHub, and a reader can go from
  clone to running app using only the README
- progress-tracker.md has a spec 10 entry per part
