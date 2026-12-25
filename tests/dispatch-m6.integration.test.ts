import { createHmac, randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { Kafka } from 'kafkajs';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv, type Env } from '../src/config/env.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  RIDER_OBSERVATION_KEY,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { recordConsumerEvent } from '../src/infrastructure/outbox/inbox.js';
import { parseEventEnvelope } from '../src/shared/kafka/event-envelope.js';
import { DOMAIN_EVENTS_TOPIC } from '../src/shared/kafka/topics.js';
import { startDispatchConsumer } from '../src/workers/dispatch.worker.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const kafkaBrokers = process.env.TOMATO_TEST_KAFKA_BROKERS;
const describeIntegration = databaseUrl && kafkaBrokers ? describe : describe.skip;

type Actor = { id: string; token: string };
type Seeded = {
  env: Env;
  app: ReturnType<typeof createApp>;
  near: { lat: number; lng: number };
  riders: Actor[];
  restaurant: Actor;
  customer: Actor;
};

function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

function uniqueNear(): { lat: number; lng: number } {
  const n = Number.parseInt(randomUUID().slice(0, 8), 16) / 0xffffffff;
  return { lat: 8 + n * 12, lng: 40 + n * 20 };
}

describeIntegration('M6 dispatch engine', () => {
  let prisma: PrismaClient;
  let redis: Redis;
  const createdRiderIds: string[] = [];
  let nearCounter = 0;

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();
  });

  afterAll(async () => {
    if (createdRiderIds.length > 0) {
      await redis.zrem(RIDER_GEO_KEY, ...createdRiderIds);
      await redis.zrem(RIDER_LAST_SEEN_KEY, ...createdRiderIds);
      await redis.del(...createdRiderIds.map((riderId) => riderLocationKey(riderId)));
    }
    await prisma.$disconnect();
    redis.disconnect();
  });

  function testEnv(): Env {
    return parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: redisUrl,
      KAFKA_BROKERS: kafkaBrokers,
      EVAL_ACTORS_ENABLED: 'true',
    });
  }

  async function seed(options?: {
    riders?: number;
    customers?: number;
    capacity?: number;
  }): Promise<Seeded> {
    nearCounter += 1;
    const near = uniqueNear();
    near.lat += nearCounter * 0.05;
    const env = testEnv();
    const app = createApp({ env, prisma, redis });
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: options?.riders ?? 1,
        restaurants: 1,
        customers: options?.customers ?? 1,
        near,
        rider_capacity: options?.capacity ?? 1,
      });
    expect(actors.status).toBe(200);
    const riders = actors.body.riders as Actor[];
    createdRiderIds.push(...riders.map((rider) => rider.id));
    return {
      env,
      app,
      near,
      riders,
      restaurant: (actors.body.restaurants as Actor[])[0]!,
      customer: (actors.body.customers as Actor[])[0]!,
    };
  }

  async function ping(
    app: Seeded['app'],
    rider: Actor,
    near: { lat: number; lng: number },
    sequence = 1,
  ) {
    const response = await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: near.lat, lng: near.lng, sequence });
    expect(response.status).toBe(200);
  }

  async function readyOrder(seeded: Seeded, customer = seeded.customer): Promise<string> {
    const menu = await request(seeded.app).get(`/api/restaurants/${seeded.restaurant.id}/menu`);
    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');
    const created = await request(seeded.app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', `m6-${randomUUID()}`)
      .send({
        restaurant_id: seeded.restaurant.id,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'M6 Road', lat: seeded.near.lat, lng: seeded.near.lng },
      });
    expect(created.status).toBe(200);
    const webhookBody = JSON.stringify({
      id: `evt_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: created.body.total },
    });
    const paid = await request(seeded.app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(seeded.env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    expect(paid.status).toBe(200);
    const accepted = await request(seeded.app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${seeded.restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(accepted.status).toBe(200);
    const ready = await request(seeded.app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${seeded.restaurant.token}`)
      .send({ status: 'READY' });
    expect(ready.status).toBe(200);
    expect(ready.body.status).toBe('READY');
    expect(ready.body.assigned_rider_id).toBeNull();
    return created.body.id as string;
  }

  async function dispatch(orderId: string, env = testEnv(), redisClient = redis): Promise<void> {
    await handleDispatchRequested({ prisma, redis: redisClient, env, orderId });
  }

  async function activeOffers(orderId: string) {
    return await prisma.offer.findMany({
      where: { orderId, status: { in: ['PENDING', 'ACCEPTED'] } },
    });
  }

  async function riderLoad(riderId: string): Promise<number> {
    const rider = await prisma.rider.findUniqueOrThrow({ where: { userId: riderId } });
    return rider.activeLoad;
  }

  it('does not assign a rider inside the READY HTTP request', async () => {
    const seeded = await seed();
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    const order = await prisma.order.findUniqueOrThrow({ where: { id: orderId } });
    expect(order.status).toBe('READY');
    expect(order.assignedRiderId).toBeNull();
    expect(await activeOffers(orderId)).toHaveLength(0);
    expect(await riderLoad(seeded.riders[0]!.id)).toBe(0);
  });

  it('offers a nearby fresh rider and lists only unexpired pending offers', async () => {
    const seeded = await seed();
    const rider = seeded.riders[0]!;
    await ping(seeded.app, rider, seeded.near);
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);

    const offers = await activeOffers(orderId);
    expect(offers).toHaveLength(1);
    expect(offers[0]?.riderId).toBe(rider.id);
    expect(await riderLoad(rider.id)).toBe(1);

    const listed = await request(seeded.app)
      .get(`/api/riders/${rider.id}/offers`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(listed.status).toBe(200);
    expect(listed.body).toEqual({
      offers: [{ offer_id: offers[0]!.id, order_id: orderId }],
    });
    expect(Object.keys(listed.body)).toEqual(['offers']);
    expect(Object.keys(listed.body.offers[0])).toEqual(['offer_id', 'order_id']);
  });

  it('excludes riders whose last ping is older than 60 seconds', async () => {
    const seeded = await seed();
    const rider = seeded.riders[0]!;
    await ping(seeded.app, rider, seeded.near);
    await redis.zadd(RIDER_LAST_SEEN_KEY, Date.now() - 61_000, rider.id);
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);
    expect(await activeOffers(orderId)).toHaveLength(0);
    expect(await riderLoad(rider.id)).toBe(0);
  });

  it('fails closed when Redis is down and does not assign from incomplete candidate data', async () => {
    const seeded = await seed();
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    const deadRedis = new Redis('redis://127.0.0.1:1', {
      lazyConnect: true,
      maxRetriesPerRequest: 1,
      enableOfflineQueue: false,
      connectTimeout: 300,
    });
    await dispatch(orderId, seeded.env, deadRedis);
    deadRedis.disconnect();
    expect(await activeOffers(orderId)).toHaveLength(0);
    expect(await riderLoad(seeded.riders[0]!.id)).toBe(0);
  });

  it('accepts an offer idempotently and rejects unavailable, expired, or foreign offers', async () => {
    const seeded = await seed({ riders: 2 });
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    await ping(seeded.app, seeded.riders[1]!, seeded.near);
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);
    const offer = (await activeOffers(orderId))[0]!;
    const rider = seeded.riders.find((candidate) => candidate.id === offer.riderId)!;
    const other = seeded.riders.find((candidate) => candidate.id !== offer.riderId)!;

    const foreign = await request(seeded.app)
      .post(`/api/riders/${other.id}/offers/${offer.id}/accept`)
      .set('Authorization', `Bearer ${other.token}`);
    expect(foreign.status).toBe(409);
    expect(foreign.body.error.code).toBe('OFFER_NOT_AVAILABLE');

    const accepted = await request(seeded.app)
      .post(`/api/riders/${rider.id}/offers/${offer.id}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(accepted.status).toBe(200);
    expect(accepted.body).toEqual({
      order_id: orderId,
      offer_id: offer.id,
      status: 'ASSIGNED',
    });

    const again = await request(seeded.app)
      .post(`/api/riders/${rider.id}/offers/${offer.id}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(again.status).toBe(200);
    expect(again.body.status).toBe('ASSIGNED');
    expect(await riderLoad(rider.id)).toBe(1);

    const listed = await request(seeded.app)
      .get(`/api/riders/${rider.id}/offers`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(listed.body).toEqual({ offers: [] });

    const expiredSeed = await seed();
    await ping(expiredSeed.app, expiredSeed.riders[0]!, expiredSeed.near);
    const expiredOrder = await readyOrder(expiredSeed);
    await dispatch(expiredOrder, expiredSeed.env);
    const expiredOffer = (await activeOffers(expiredOrder))[0]!;
    await prisma.offer.update({
      where: { id: expiredOffer.id },
      data: { expiresAt: new Date(0) },
    });
    const expiredAccept = await request(expiredSeed.app)
      .post(`/api/riders/${expiredSeed.riders[0]!.id}/offers/${expiredOffer.id}/accept`)
      .set('Authorization', `Bearer ${expiredSeed.riders[0]!.token}`);
    expect(expiredAccept.status).toBe(409);
    expect(expiredAccept.body.error.code).toBe('OFFER_NOT_AVAILABLE');
  });

  it('creates one active offer when the same order is dispatched concurrently', async () => {
    const seeded = await seed({ capacity: 2 });
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    await Promise.all(Array.from({ length: 8 }, () => dispatch(orderId, seeded.env)));
    expect(await activeOffers(orderId)).toHaveLength(1);
    expect(await riderLoad(seeded.riders[0]!.id)).toBe(1);
  });

  it('never lets a capacity-1 rider take two simultaneous READY orders', async () => {
    const seeded = await seed({ customers: 2, capacity: 1 });
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const first = await readyOrder(seeded, seeded.customer);
    const customers = await request(seeded.app).post('/api/eval/actors').send({
      riders: 0,
      restaurants: 0,
      customers: 1,
      near: seeded.near,
      rider_capacity: 1,
    });
    const secondCustomer = (customers.body.customers as Actor[])[0]!;
    const second = await readyOrder(seeded, secondCustomer);
    await Promise.all([dispatch(first, seeded.env), dispatch(second, seeded.env)]);
    expect(await riderLoad(seeded.riders[0]!.id)).toBeLessThanOrEqual(1);
    const reserved = await prisma.offer.count({
      where: {
        riderId: seeded.riders[0]!.id,
        status: { in: ['PENDING', 'ACCEPTED'] },
      },
    });
    expect(reserved).toBeLessThanOrEqual(1);
  });

  it('never lets a capacity-2 rider exceed two reservations', async () => {
    const seeded = await seed({ customers: 3, capacity: 2 });
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const extra = await request(seeded.app).post('/api/eval/actors').send({
      riders: 0,
      restaurants: 0,
      customers: 2,
      near: seeded.near,
      rider_capacity: 2,
    });
    const orderIds = [
      await readyOrder(seeded, seeded.customer),
      await readyOrder(seeded, (extra.body.customers as Actor[])[0]!),
      await readyOrder(seeded, (extra.body.customers as Actor[])[1]!),
    ];
    await Promise.all(orderIds.map((orderId) => dispatch(orderId, seeded.env)));
    expect(await riderLoad(seeded.riders[0]!.id)).toBeLessThanOrEqual(2);
    const reserved = await prisma.offer.count({
      where: {
        riderId: seeded.riders[0]!.id,
        status: { in: ['PENDING', 'ACCEPTED'] },
      },
    });
    expect(reserved).toBeLessThanOrEqual(2);
  });

  it('releases capacity once on reject, offers the next rider, and skips the rejector during cooldown', async () => {
    const seeded = await seed({ riders: 2, capacity: 1 });
    const first = seeded.riders[0]!;
    const second = seeded.riders[1]!;
    await ping(seeded.app, first, seeded.near);
    await ping(seeded.app, second, { lat: seeded.near.lat + 0.001, lng: seeded.near.lng });
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);
    const offer = (await activeOffers(orderId))[0]!;
    expect(offer.riderId).toBe(first.id);

    const rejected = await request(seeded.app)
      .post(`/api/riders/${first.id}/offers/${offer.id}/reject`)
      .set('Authorization', `Bearer ${first.token}`);
    expect(rejected.status).toBe(200);
    expect(rejected.body).toEqual({ offer_id: offer.id, status: 'REJECTED' });
    expect(await riderLoad(first.id)).toBe(0);

    const rejectedAgain = await request(seeded.app)
      .post(`/api/riders/${first.id}/offers/${offer.id}/reject`)
      .set('Authorization', `Bearer ${first.token}`);
    expect(rejectedAgain.status).toBe(200);
    expect(await riderLoad(first.id)).toBe(0);

    await dispatch(orderId, seeded.env);
    const next = await activeOffers(orderId);
    expect(next).toHaveLength(1);
    expect(next[0]?.riderId).toBe(second.id);
    expect(await riderLoad(first.id)).toBe(0);
    expect(await riderLoad(second.id)).toBe(1);
  });

  it('expires a due offer once, releases capacity, and enqueues the next dispatch', async () => {
    const seeded = await seed();
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);
    const offer = (await activeOffers(orderId))[0]!;
    await prisma.offer.update({
      where: { id: offer.id },
      data: { expiresAt: new Date(0) },
    });
    await expireDueOffers({ prisma, redis, env: seeded.env });
    await expireDueOffers({ prisma, redis, env: seeded.env });
    const stored = await prisma.offer.findUniqueOrThrow({ where: { id: offer.id } });
    expect(stored.status).toBe('EXPIRED');
    expect(stored.reservationReleasedAt).not.toBeNull();
    expect(await riderLoad(seeded.riders[0]!.id)).toBe(0);
    const retries = await prisma.outboxEvent.findMany({
      where: { aggregateId: orderId, eventType: 'dispatch.requested' },
    });
    expect(retries.length).toBeGreaterThanOrEqual(2);
  });

  it('leaves one outcome for accept versus expiry and does not leak capacity', async () => {
    const seeded = await seed();
    const rider = seeded.riders[0]!;
    await ping(seeded.app, rider, seeded.near);
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);
    const offer = (await activeOffers(orderId))[0]!;
    await prisma.offer.update({
      where: { id: offer.id },
      data: { expiresAt: new Date() },
    });

    const [acceptResult] = await Promise.all([
      request(seeded.app)
        .post(`/api/riders/${rider.id}/offers/${offer.id}/accept`)
        .set('Authorization', `Bearer ${rider.token}`),
      expireDueOffers({ prisma, redis, env: seeded.env }),
    ]);

    const storedOffer = await prisma.offer.findUniqueOrThrow({ where: { id: offer.id } });
    const storedOrder = await prisma.order.findUniqueOrThrow({ where: { id: orderId } });
    const load = await riderLoad(rider.id);
    if (acceptResult.status === 200) {
      expect(storedOffer.status).toBe('ACCEPTED');
      expect(storedOrder.assignedRiderId).toBe(rider.id);
      expect(load).toBe(1);
    } else {
      expect(acceptResult.status).toBe(409);
      expect(acceptResult.body.error.code).toBe('OFFER_NOT_AVAILABLE');
      expect(storedOffer.status).toBe('EXPIRED');
      expect(storedOrder.assignedRiderId).toBeNull();
      expect(load).toBe(0);
    }
  });

  it('leaves one outcome for accept versus cancel and keeps capacity correct', async () => {
    const seeded = await seed();
    const rider = seeded.riders[0]!;
    await ping(seeded.app, rider, seeded.near);
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);
    const offer = (await activeOffers(orderId))[0]!;

    const [acceptResult, cancelResult] = await Promise.all([
      request(seeded.app)
        .post(`/api/riders/${rider.id}/offers/${offer.id}/accept`)
        .set('Authorization', `Bearer ${rider.token}`),
      request(seeded.app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${seeded.restaurant.token}`)
        .send({ status: 'CANCELLED', reason: 'Restaurant cannot fulfil this order' }),
    ]);

    const storedOrder = await prisma.order.findUniqueOrThrow({ where: { id: orderId } });
    const storedOffer = await prisma.offer.findUniqueOrThrow({ where: { id: offer.id } });
    const load = await riderLoad(rider.id);
    expect(load).toBeGreaterThanOrEqual(0);
    expect(load).toBeLessThanOrEqual(1);
    if (storedOrder.status === 'CANCELLED') {
      expect(storedOrder.assignedRiderId).toBeNull();
      expect(['CANCELLED', 'REJECTED', 'EXPIRED']).toContain(storedOffer.status);
      expect(load).toBe(0);
      expect(cancelResult.status).toBe(200);
    } else {
      expect(acceptResult.status).toBe(200);
      expect(storedOrder.assignedRiderId).toBe(rider.id);
      expect(storedOffer.status).toBe('ACCEPTED');
      expect(load).toBe(1);
    }
  });

  it('decrements capacity once for duplicate concurrent DELIVERED updates', async () => {
    const seeded = await seed();
    const rider = seeded.riders[0]!;
    await ping(seeded.app, rider, seeded.near);
    const orderId = await readyOrder(seeded);
    await dispatch(orderId, seeded.env);
    const offer = (await activeOffers(orderId))[0]!;
    const accepted = await request(seeded.app)
      .post(`/api/riders/${rider.id}/offers/${offer.id}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(accepted.status).toBe(200);
    const picked = await request(seeded.app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });
    expect(picked.status).toBe(200);
    expect(await riderLoad(rider.id)).toBe(1);

    const deliveries = await Promise.all([
      request(seeded.app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ status: 'DELIVERED' }),
      request(seeded.app)
        .post(`/api/orders/${orderId}/status`)
        .set('Authorization', `Bearer ${rider.token}`)
        .send({ status: 'DELIVERED' }),
    ]);
    expect(deliveries.every((result) => result.status === 200)).toBe(true);
    expect(await riderLoad(rider.id)).toBe(0);
    const stored = await prisma.offer.findUniqueOrThrow({ where: { id: offer.id } });
    expect(stored.status).toBe('COMPLETED');
  });

  it('creates one logical offer for duplicate dispatch.requested handling and inbox replay', async () => {
    const seeded = await seed({ capacity: 2 });
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    const eventId = randomUUID();
    await dispatch(orderId, seeded.env);
    await dispatch(orderId, seeded.env);
    expect(await recordConsumerEvent(prisma, 'tomato-dispatch', eventId)).toBe('recorded');
    expect(await recordConsumerEvent(prisma, 'tomato-dispatch', eventId)).toBe('duplicate');
    await dispatch(orderId, seeded.env);
    expect(await activeOffers(orderId)).toHaveLength(1);
    expect(await riderLoad(seeded.riders[0]!.id)).toBe(1);
  });

  it('reassigns an accepted rider who goes offline before pickup and does not reassign after PICKED_UP', async () => {
    const before = await seed({ riders: 2 });
    await ping(before.app, before.riders[0]!, before.near);
    await ping(before.app, before.riders[1]!, {
      lat: before.near.lat + 0.001,
      lng: before.near.lng,
    });
    const orderId = await readyOrder(before);
    await dispatch(orderId, before.env);
    const offer = (await activeOffers(orderId))[0]!;
    const assignedRider = before.riders.find((rider) => rider.id === offer.riderId)!;
    const accepted = await request(before.app)
      .post(`/api/riders/${assignedRider.id}/offers/${offer.id}/accept`)
      .set('Authorization', `Bearer ${assignedRider.token}`);
    expect(accepted.status).toBe(200);

    // An API was up and Redis has been watched without a gap for longer than the offline window.
    const watchedSince = { since: Date.now() - 120_000, last: Date.now(), api: Date.now() };
    await redis.hset(RIDER_OBSERVATION_KEY, watchedSince);
    await redis.zadd(RIDER_LAST_SEEN_KEY, Date.now() - 61_000, assignedRider.id);
    await expireDueOffers({ prisma, redis, env: before.env });
    const afterOffline = await prisma.order.findUniqueOrThrow({ where: { id: orderId } });
    expect(afterOffline.status).toBe('READY');
    expect(afterOffline.assignedRiderId).toBeNull();
    expect(await riderLoad(assignedRider.id)).toBe(0);

    const afterPickup = await seed();
    const rider = afterPickup.riders[0]!;
    await ping(afterPickup.app, rider, afterPickup.near);
    const pickedOrder = await readyOrder(afterPickup);
    await dispatch(pickedOrder, afterPickup.env);
    const pickedOffer = (await activeOffers(pickedOrder))[0]!;
    await request(afterPickup.app)
      .post(`/api/riders/${rider.id}/offers/${pickedOffer.id}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    const picked = await request(afterPickup.app)
      .post(`/api/orders/${pickedOrder}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });
    expect(picked.status).toBe(200);
    await redis.hset(RIDER_OBSERVATION_KEY, {
      ...watchedSince,
      last: Date.now(),
      api: Date.now(),
    });
    await redis.zadd(RIDER_LAST_SEEN_KEY, Date.now() - 61_000, rider.id);
    await expireDueOffers({ prisma, redis, env: afterPickup.env });
    const stillAssigned = await prisma.order.findUniqueOrThrow({ where: { id: pickedOrder } });
    expect(stillAssigned.status).toBe('PICKED_UP');
    expect(stillAssigned.assignedRiderId).toBe(rider.id);
    expect(await riderLoad(rider.id)).toBe(1);
  });

  it('resumes unpublished dispatch work and pending offers after a simulated worker restart', async () => {
    const seeded = await seed();
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    const unpublished = await prisma.outboxEvent.findFirst({
      where: { aggregateId: orderId, eventType: 'dispatch.requested', publishedAt: null },
    });
    expect(unpublished).not.toBeNull();
    expect(await activeOffers(orderId)).toHaveLength(0);

    await dispatch(orderId, seeded.env);
    const offer = (await activeOffers(orderId))[0]!;
    expect(offer.status).toBe('PENDING');

    await prisma.offer.update({
      where: { id: offer.id },
      data: { expiresAt: new Date(0) },
    });
    await expireDueOffers({ prisma, redis, env: seeded.env });
    const stored = await prisma.offer.findUniqueOrThrow({ where: { id: offer.id } });
    expect(stored.status).toBe('EXPIRED');
    expect(await riderLoad(seeded.riders[0]!.id)).toBe(0);
  });

  it('expires a due pending offer even when more than 25 unexpired pending offers exist', async () => {
    const seeded = await seed();
    const fillerOfferIds: string[] = [];

    for (let index = 0; index < 26; index += 1) {
      const riderId = randomUUID();
      const customerId = randomUUID();
      const orderId = randomUUID();
      const offerId = randomUUID();
      createdRiderIds.push(riderId);
      await prisma.user.create({ data: { id: riderId, role: 'RIDER' } });
      await prisma.rider.create({
        data: { userId: riderId, capacity: 1, activeLoad: 1 },
      });
      await prisma.user.create({ data: { id: customerId, role: 'CUSTOMER' } });
      await prisma.customer.create({ data: { userId: customerId } });
      await prisma.order.create({
        data: {
          id: orderId,
          customerId,
          restaurantId: seeded.restaurant.id,
          status: 'READY',
          paymentStatus: 'SUCCEEDED',
          dispatchStatus: 'QUEUED',
          totalPaise: 19900,
          deliveryLine1: 'M6 expiry backlog',
          deliveryLat: seeded.near.lat,
          deliveryLng: seeded.near.lng,
        },
      });
      await prisma.offer.create({
        data: {
          id: offerId,
          orderId,
          riderId,
          dispatchRound: 0,
          status: 'PENDING',
          expiresAt: new Date(Date.now() + 60 * 60 * 1000 + index),
        },
      });
      await redis.zadd(RIDER_LAST_SEEN_KEY, Date.now(), riderId);
      fillerOfferIds.push(offerId);
    }

    const expiredRiderId = randomUUID();
    const expiredCustomerId = randomUUID();
    const expiredOrderId = randomUUID();
    const expiredOfferId = randomUUID();
    createdRiderIds.push(expiredRiderId);
    await prisma.user.create({ data: { id: expiredRiderId, role: 'RIDER' } });
    await prisma.rider.create({
      data: { userId: expiredRiderId, capacity: 1, activeLoad: 1 },
    });
    await prisma.user.create({ data: { id: expiredCustomerId, role: 'CUSTOMER' } });
    await prisma.customer.create({ data: { userId: expiredCustomerId } });
    await prisma.order.create({
      data: {
        id: expiredOrderId,
        customerId: expiredCustomerId,
        restaurantId: seeded.restaurant.id,
        status: 'READY',
        paymentStatus: 'SUCCEEDED',
        dispatchStatus: 'QUEUED',
        totalPaise: 19900,
        deliveryLine1: 'M6 expired offer',
        deliveryLat: seeded.near.lat,
        deliveryLng: seeded.near.lng,
      },
    });
    await prisma.offer.create({
      data: {
        id: expiredOfferId,
        orderId: expiredOrderId,
        riderId: expiredRiderId,
        dispatchRound: 0,
        status: 'PENDING',
        expiresAt: new Date(0),
      },
    });

    await expireDueOffers({ prisma, redis, env: seeded.env });

    const expired = await prisma.offer.findUniqueOrThrow({ where: { id: expiredOfferId } });
    expect(expired.status).toBe('EXPIRED');
    expect(expired.reservationReleasedAt).not.toBeNull();
    const remainingFillers = await prisma.offer.count({
      where: { id: { in: fillerOfferIds }, status: 'PENDING' },
    });
    expect(remainingFillers).toBe(26);
  }, 30_000);

  it('skips an invalid Kafka envelope and still offers the later valid dispatch.requested', async () => {
    const seeded = await seed();
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    expect(await activeOffers(orderId)).toHaveLength(0);

    const kafka = new Kafka({
      clientId: `m6-poison-${randomUUID()}`,
      brokers: kafkaBrokers!.split(','),
      connectionTimeout: 5000,
      requestTimeout: 10000,
    });
    await ensureDomainTopics({
      kafka,
      partitions: 3,
      retentionMs: 86_400_000,
      retentionBytes: 1_073_741_824,
    });

    const eventId = randomUUID();
    const invalidEnvelope = JSON.stringify({ not: 'an-envelope' });
    const markerEnvelope = JSON.stringify({ marker: true });
    expect(() => JSON.parse(invalidEnvelope) as unknown).not.toThrow();
    expect(() => JSON.parse(markerEnvelope) as unknown).not.toThrow();
    expect(() => parseEventEnvelope(JSON.parse(invalidEnvelope) as unknown)).toThrow();
    expect(() => parseEventEnvelope(JSON.parse(markerEnvelope) as unknown)).toThrow();

    const producer = kafka.producer({ allowAutoTopicCreation: false });
    await producer.connect();
    await producer.send({
      topic: DOMAIN_EVENTS_TOPIC,
      messages: [
        { key: orderId, value: '{not-valid-json' },
        { key: orderId, value: invalidEnvelope },
        { key: orderId, value: markerEnvelope },
        {
          key: orderId,
          value: JSON.stringify({
            event_id: eventId,
            event_type: 'dispatch.requested',
            schema_version: 1,
            occurred_at: new Date().toISOString(),
            aggregate_id: orderId,
            correlation_id: eventId,
            causation_id: eventId,
            payload: { order_id: orderId },
          }),
        },
      ],
    });
    await producer.disconnect();

    const consumer = await startDispatchConsumer({
      prisma,
      redis,
      kafka,
      env: seeded.env,
    });
    try {
      const started = Date.now();
      while (Date.now() - started < 30_000) {
        if ((await activeOffers(orderId)).length === 1) {
          break;
        }
        await new Promise((resolve) => {
          setTimeout(resolve, 200);
        });
      }
      const offers = await activeOffers(orderId);
      expect(offers).toHaveLength(1);
      expect(offers[0]?.orderId).toBe(orderId);
      expect(await riderLoad(offers[0]!.riderId)).toBe(1);
    } finally {
      await consumer.stop();
    }
  }, 45_000);

  it('skips a schema-valid dispatch.requested with an unusable order id and still offers the later valid event', async () => {
    const seeded = await seed();
    await ping(seeded.app, seeded.riders[0]!, seeded.near);
    const orderId = await readyOrder(seeded);
    expect(await activeOffers(orderId)).toHaveLength(0);

    const kafka = new Kafka({
      clientId: `m6-order-id-${randomUUID()}`,
      brokers: kafkaBrokers!.split(','),
      connectionTimeout: 5000,
      requestTimeout: 10000,
    });
    await ensureDomainTopics({
      kafka,
      partitions: 3,
      retentionMs: 86_400_000,
      retentionBytes: 1_073_741_824,
    });

    const poisonEventId = randomUUID();
    const skipEventId = randomUUID();
    const validEventId = randomUUID();
    const unusedAggregateId = randomUUID();
    const poisonWithFallback = {
      event_id: poisonEventId,
      event_type: 'dispatch.requested',
      schema_version: 1,
      occurred_at: new Date().toISOString(),
      aggregate_id: unusedAggregateId,
      correlation_id: poisonEventId,
      causation_id: poisonEventId,
      payload: { order_id: 'not-a-uuid' },
    };
    const poisonWithoutUsableId = {
      event_id: skipEventId,
      event_type: 'dispatch.requested',
      schema_version: 1,
      occurred_at: new Date().toISOString(),
      aggregate_id: '00000000-0000-0000-0000-000000000000',
      correlation_id: skipEventId,
      causation_id: skipEventId,
      payload: { order_id: 'not-a-uuid' },
    };
    expect(parseEventEnvelope(poisonWithFallback).payload.order_id).toBe('not-a-uuid');
    expect(parseEventEnvelope(poisonWithoutUsableId).aggregate_id).toBe(
      '00000000-0000-0000-0000-000000000000',
    );

    const producer = kafka.producer({ allowAutoTopicCreation: false });
    await producer.connect();
    await producer.send({
      topic: DOMAIN_EVENTS_TOPIC,
      messages: [
        { key: orderId, value: JSON.stringify(poisonWithFallback) },
        { key: orderId, value: JSON.stringify(poisonWithoutUsableId) },
        {
          key: orderId,
          value: JSON.stringify({
            event_id: validEventId,
            event_type: 'dispatch.requested',
            schema_version: 1,
            occurred_at: new Date().toISOString(),
            aggregate_id: orderId,
            correlation_id: validEventId,
            causation_id: validEventId,
            payload: { order_id: orderId },
          }),
        },
      ],
    });
    await producer.disconnect();

    const consumer = await startDispatchConsumer({
      prisma,
      redis,
      kafka,
      env: seeded.env,
    });
    try {
      const started = Date.now();
      while (Date.now() - started < 30_000) {
        if ((await activeOffers(orderId)).length === 1) {
          break;
        }
        await new Promise((resolve) => {
          setTimeout(resolve, 200);
        });
      }
      const offers = await activeOffers(orderId);
      expect(offers).toHaveLength(1);
      expect(offers[0]?.orderId).toBe(orderId);
      expect(await riderLoad(offers[0]!.riderId)).toBe(1);
    } finally {
      await consumer.stop();
    }
  }, 45_000);
});
