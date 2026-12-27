import { type Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import {
  riderLocationKey,
  TRACKING_EVENTS_CHANNEL,
} from '../src/infrastructure/redis/location-keys.js';
import { readRiderLocation } from '../src/modules/tracking/location-read.js';
import { openDispatchFixture, type DispatchFixture } from './helpers/dispatch.js';
import { postPing, seedActors, waitFor, type SeededActors } from './helpers/integration.js';

const MICROSECONDS = 1_798_000_000_123_456;

/** Every digit of a large sequence number counts. */
describe('large location sequence numbers', () => {
  let fixture: DispatchFixture;
  let subscriber: Redis;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;
  const messages: string[] = [];

  beforeAll(async () => {
    fixture = await openDispatchFixture(10);
    app = createApp({ env: fixture.env, prisma: fixture.prisma, redis: fixture.redis });
    actors = await seedActors(app, { riders: 6 });
    subscriber = fixture.redis.duplicate();
    subscriber.on('message', (_channel, message) => messages.push(message));
    await subscriber.subscribe(TRACKING_EVENTS_CHANNEL);
  }, 60_000);

  afterAll(async () => {
    subscriber?.disconnect();
    await fixture?.close();
  }, 30_000);

  async function expectAnswers(rider: number, steps: Array<[number, number]>): Promise<void> {
    for (const [sequence, status] of steps) {
      const response = await postPing(app, actors.riders[rider]!, actors.near, sequence);
      expect([sequence, response.status]).toEqual([sequence, status]);
    }
  }

  it('refuses duplicate and older microsecond timestamps and accepts the next one', async () => {
    await expectAnswers(0, [
      [MICROSECONDS, 200],
      [MICROSECONDS, 409],
      [MICROSECONDS - 1, 409],
      [MICROSECONDS + 1, 200],
      [MICROSECONDS, 409],
      [MICROSECONDS + 2, 200],
    ]);
    const stored = await readRiderLocation(fixture.redis, actors.riders[0]!.id);
    expect(stored?.sequence).toBe(MICROSECONDS + 2);
  });

  it('is exact up to the largest accepted number', async () => {
    const max = Number.MAX_SAFE_INTEGER;
    await expectAnswers(1, [
      [max - 1, 200],
      [max - 1, 409],
      [max, 200],
      [max, 409],
      [max - 1, 409],
    ]);
  });

  it('orders pings without a number by arrival, also mixed with numbered ones', async () => {
    const rider = actors.riders[5]!;
    const send = async (body: object) =>
      await request(app)
        .post(`/api/riders/${rider.id}/location`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send(body);
    const { lat, lng } = actors.near;
    const answers: Array<[number, unknown]> = [];
    for (const body of [
      { lat, lng },
      { lat: lat + 0.001, lng, speed: 20, timestamp: 'now' },
      { lat, lng, sequence: 2 },
      { lat, lng, sequence: MICROSECONDS },
      { lat: lat + 0.002, lng },
    ]) {
      const response = await send(body);
      answers.push([response.status, response.body.sequence]);
    }
    expect(answers).toEqual([
      [200, 1],
      [200, 2],
      [409, undefined],
      [200, MICROSECONDS],
      [200, MICROSECONDS + 1],
    ]);
    const stored = await readRiderLocation(fixture.redis, rider.id);
    expect(stored).toMatchObject({ lat: lat + 0.002, sequence: MICROSECONDS + 1 });

    // Pings at the same moment are all accepted, each with its own number.
    const together = await Promise.all(Array.from({ length: 10 }, () => send({ lat, lng })));
    expect(together.map((response) => response.status)).toEqual(Array(10).fill(200));
    expect(new Set(together.map((response) => response.body.sequence as number)).size).toBe(10);
  });

  it('compares numbers, not text, when the digit count changes', async () => {
    await expectAnswers(2, [
      [0, 200],
      [0, 409],
      [9, 200],
      [10, 200],
      [9, 409],
      [100, 200],
      [99, 409],
      [1000, 200],
    ]);
  });

  it.each([
    [MICROSECONDS, '1.7980000001235e+15'],
    [179_800_000_012_345, '1.7980000001234e+14'],
  ])('still accepts newer pings after an upgrade that finds %i rounded', async (last, rounded) => {
    const rider = actors.riders[4]!;
    const key = riderLocationKey(rider.id);
    // How earlier versions stored the number.
    await fixture.redis.del(key);
    await fixture.redis.hset(key, 'sequence', rounded);
    await expectAnswers(4, [
      [last - 1_000_000, 409],
      [last + 1_000_000, 200],
      [last + 1_000_000, 409],
    ]);
    expect(await fixture.redis.hget(key, 'sequence')).toBe(String(last + 1_000_000));
  });

  it('publishes the exact number, and nothing for a refused ping', async () => {
    const rider = actors.riders[3]!;
    const mine = () => messages.filter((message) => message.includes(rider.id));
    await expectAnswers(3, [
      [MICROSECONDS, 200],
      [MICROSECONDS, 409],
      [MICROSECONDS + 1, 200],
    ]);
    await waitFor('both messages', async () => mine().length >= 2);
    expect(mine().map((message) => JSON.parse(message) as unknown)).toEqual(
      [MICROSECONDS, MICROSECONDS + 1].map((sequence) => ({
        rider_id: rider.id,
        // Lua's JSON encoder keeps 14 digits, far below the accuracy of any position.
        lat: expect.closeTo(actors.near.lat, 9) as number,
        lng: expect.closeTo(actors.near.lng, 9) as number,
        received_at_ms: expect.any(Number) as number,
        sequence,
      })),
    );
    expect(await fixture.redis.hget(riderLocationKey(rider.id), 'sequence')).toBe(
      String(MICROSECONDS + 1),
    );
  });
});
