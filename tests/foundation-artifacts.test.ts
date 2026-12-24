import { readFileSync } from 'node:fs';
import path from 'node:path';
import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { repoRoot } from './helpers/process.js';

function readRepoFile(relativePath: string): string {
  return readFileSync(path.join(repoRoot, relativePath), 'utf8');
}

describe('M1 foundation artifacts', () => {
  it('defines Compose services api, worker, redis, and kafka without a postgres service', () => {
    const compose = readRepoFile('docker-compose.yml');

    expect(compose).toMatch(/^\s{2}api:\s*$/m);
    expect(compose).toMatch(/^\s{2}worker:\s*$/m);
    expect(compose).toMatch(/^\s{2}redis:\s*$/m);
    expect(compose).toMatch(/^\s{2}kafka:\s*$/m);
    expect(compose).not.toMatch(/^\s{2}postgres:\s*$/m);
    expect(compose).not.toMatch(/image:\s*postgres/i);
    expect(compose).toContain('KAFKA_LOG_DIRS: /var/lib/kafka/data');
    expect(compose).toContain('kafka-data:/var/lib/kafka/data');
  });

  it('includes required schema constraints and outbox lease columns in migration SQL', () => {
    const migration = readRepoFile('prisma/migrations/20261222110000_init/migration.sql');
    const schema = readRepoFile('prisma/schema.prisma');

    expect(migration).toContain(
      'CONSTRAINT "riders_active_load_bounds" CHECK ("active_load" >= 0 AND "active_load" <= "capacity")',
    );
    expect(migration).toContain(
      'CREATE UNIQUE INDEX "offers_one_active_per_order_idx" ON "offers"("order_id") WHERE "status" IN (\'PENDING\', \'ACCEPTED\')',
    );
    expect(migration).toContain(
      'CREATE UNIQUE INDEX "idempotency_records_actor_id_idempotency_key_key" ON "idempotency_records"("actor_id", "idempotency_key")',
    );
    expect(migration).toContain(
      'CONSTRAINT "payment_webhook_events_pkey" PRIMARY KEY ("event_id")',
    );
    expect(migration).toContain(
      'CONSTRAINT "consumer_inbox_pkey" PRIMARY KEY ("consumer_name","event_id")',
    );
    expect(migration).toContain('"locked_by" TEXT');
    expect(migration).toContain('"locked_at" TIMESTAMPTZ(6)');
    expect(migration).toContain('"lease_expires_at" TIMESTAMPTZ(6)');

    expect(schema).toContain('lockedBy');
    expect(schema).toContain('lockedAt');
    expect(schema).toContain('leaseExpiresAt');
    expect(schema).toContain('@@unique([actorId, idempotencyKey])');
    expect(schema).toContain('@@id([consumerName, eventId])');
  });

  it('does not expose later-module HTTP routes from the M1 app', async () => {
    const app = createApp();
    const laterModulePaths = [
      '/api/eval/actors',
      '/api/orders',
      '/api/payments/webhook',
      '/api/support/ask',
      '/api/ops/delays',
    ];

    for (const routePath of laterModulePaths) {
      const response = await request(app).get(routePath);
      expect(response.status).toBe(404);
      expect(response.body.error.code).toBe('NOT_FOUND');
    }
  });

  it('exposes OpenAPI JSON and docs from the foundation app', async () => {
    const app = createApp();
    const openapi = await request(app).get('/openapi.json');
    expect(openapi.status).toBe(200);
    expect(openapi.body.openapi).toBe('3.0.3');
    expect(openapi.body.paths['/api/orders']).toBeDefined();
    const docs = await request(app).get('/docs');
    expect(docs.status).toBe(200);
    expect(docs.text).toContain('/openapi.json');
  });
});
