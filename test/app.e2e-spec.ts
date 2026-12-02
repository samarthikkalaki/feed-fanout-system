import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import request from 'supertest';
import { configureApp } from '../src/app-setup.js';
import { AppModule } from '../src/app.module.js';
import { PrismaService } from '../src/prisma/prisma.service.js';

// E2E smoke suite (spec 10 Part 3). Boots the real AppModule in-process
// against the running Docker Compose stack (Postgres, Kafka, Redis,
// Elasticsearch) and drives it over HTTP. Every run uses fresh usernames and
// content, so it needs no database reset and can run repeatedly.
//
// Only one app instance should be consuming post.created while this runs
// (stop any dev server first), or the fan-out/indexing of this run's posts
// may land in another process.

const RATE_LIMIT_POSTS_MAX = 3;
const RATE_LIMIT_POSTS_WINDOW_SECONDS = 60;

// Fan-out and indexing are asynchronous, so the feed and search steps poll
// for up to this long instead of sleeping a fixed time.
const POLL_TIMEOUT_MS = 10_000;
const POLL_INTERVAL_MS = 250;

interface UserBody {
  id: string;
  username: string;
  followerCount: number;
}

interface PostBody {
  id: string;
  authorId: string;
  content: string;
}

interface FeedItemBody {
  postId: string;
}

async function pollUntil<T>(
  read: () => Promise<T>,
  isDone: (value: T) => boolean,
): Promise<T> {
  const deadline = Date.now() + POLL_TIMEOUT_MS;
  let value = await read();
  while (!isDone(value) && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
    value = await read();
  }
  return value;
}

describe('Feed fan-out (e2e)', () => {
  // Lowercase letters and digits only, so the search word is one
  // Elasticsearch token.
  const runId = `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
  const searchWord = `quokka${runId}`;

  let app: INestApplication;
  const savedEnv: Record<string, string | undefined> = {};

  beforeAll(async () => {
    // A low post limit for the 429 flow, set before the app (and its
    // RateLimitGuard) is created. Real environment variables take precedence
    // over .env in @nestjs/config, so .env itself is never touched.
    const overrides = {
      RATE_LIMIT_POSTS_MAX: String(RATE_LIMIT_POSTS_MAX),
      RATE_LIMIT_POSTS_WINDOW_SECONDS: String(RATE_LIMIT_POSTS_WINDOW_SECONDS),
    };
    for (const [name, value] of Object.entries(overrides)) {
      savedEnv[name] = process.env[name];
      process.env[name] = value;
    }

    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();
    app = moduleRef.createNestApplication();
    configureApp(app);
    await app.init();
  });

  afterAll(async () => {
    // Runs every onModuleDestroy: both Kafka consumers leave their groups,
    // and the producer, Redis and Elasticsearch clients disconnect.
    await app?.close();
    for (const [name, value] of Object.entries(savedEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  });

  const http = () => request(app.getHttpServer());

  async function createUser(label: string): Promise<UserBody> {
    const res = await http()
      .post('/users')
      .send({ username: `e2e_${label}_${runId}` })
      .expect(201);
    return res.body as UserBody;
  }

  let userA: UserBody;
  let userB: UserBody;
  let postByB: PostBody;

  it('1. user A follows user B, and B has 1 follower', async () => {
    userA = await createUser('a');
    userB = await createUser('b');

    await http()
      .post('/follows')
      .send({ followerId: userA.id, followingId: userB.id })
      .expect(201);

    const b = await http().get(`/users/${userB.id}`).expect(200);
    expect((b.body as UserBody).followerCount).toBe(1);

    const followers = await http()
      .get(`/users/${userB.id}/followers`)
      .expect(200);
    expect(followers.body).toEqual({
      followerCount: 1,
      followerIds: [userA.id],
    });
  });

  it("2. B's post appears in A's feed", async () => {
    const res = await http()
      .post('/posts')
      .send({ authorId: userB.id, content: `E2E post ${searchWord} #e2e` })
      .expect(201);
    postByB = res.body as PostBody;

    const feed = await pollUntil(
      async () =>
        (await http().get('/feed').query({ userId: userA.id }).expect(200))
          .body as FeedItemBody[],
      (items) => items.some((item) => item.postId === postByB.id),
    );
    expect(feed.map((item) => item.postId)).toContain(postByB.id);
  });

  it('3. the same post is found via search', async () => {
    const results = await pollUntil(
      async () =>
        (await http().get('/search').query({ q: searchWord }).expect(200))
          .body as FeedItemBody[],
      (items) => items.some((item) => item.postId === postByB.id),
    );
    expect(results.map((item) => item.postId)).toContain(postByB.id);
  });

  it('4. over the rate limit, POST /posts returns 429 and creates no post', async () => {
    const author = await createUser('c');

    for (let i = 1; i <= RATE_LIMIT_POSTS_MAX; i++) {
      await http()
        .post('/posts')
        .send({ authorId: author.id, content: `allowed post ${i}` })
        .expect(201);
    }

    const rejected = await http()
      .post('/posts')
      .send({ authorId: author.id, content: 'one too many' })
      .expect(429);
    expect((rejected.body as { message: string }).message).toContain(
      `at most ${RATE_LIMIT_POSTS_MAX} posts per ${RATE_LIMIT_POSTS_WINDOW_SECONDS} seconds`,
    );

    const postCount = await app
      .get(PrismaService)
      .post.count({ where: { authorId: author.id } });
    expect(postCount).toBe(RATE_LIMIT_POSTS_MAX);
  });
});
