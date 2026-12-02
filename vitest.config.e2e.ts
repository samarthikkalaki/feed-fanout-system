import { defineConfig } from 'vitest/config';
import tsconfigPaths from 'vite-tsconfig-paths';

// E2E smoke suite (spec 10 Part 3): boots the real AppModule in-process
// against the running Docker Compose stack. `npm test` stays unit-only: the
// unit config matches `*.spec.ts`, which `*.e2e-spec.ts` files don't.
export default defineConfig({
  plugins: [tsconfigPaths()],
  test: {
    globals: true,
    root: './',
    include: ['test/**/*.e2e-spec.ts'],
    // Flows share one app instance and run in order; the async steps poll
    // for up to 10s, and booting/closing the app (Kafka consumers joining and
    // leaving their groups) takes a few seconds.
    fileParallelism: false,
    testTimeout: 20_000,
    hookTimeout: 60_000,
  },
});
