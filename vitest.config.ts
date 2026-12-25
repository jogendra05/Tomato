import { configDefaults, defineConfig } from 'vitest/config';

const INTEGRATION_TESTS = 'tests/**/*.integration.test.ts';

export default defineConfig({
  test: {
    environment: 'node',
    setupFiles: ['tests/setup.ts'],
    restoreMocks: true,
    projects: [
      {
        extends: true,
        test: {
          name: 'unit',
          include: ['tests/**/*.test.ts'],
          exclude: [...configDefaults.exclude, INTEGRATION_TESTS],
        },
      },
      {
        extends: true,
        test: {
          name: 'integration',
          include: [INTEGRATION_TESTS],
          // Fails the run when PostgreSQL, Redis or Kafka is missing instead of skipping.
          globalSetup: ['tests/integration.global-setup.ts'],
        },
      },
    ],
  },
});
