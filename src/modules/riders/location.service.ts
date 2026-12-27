import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { applyLocationUpdate } from '../../infrastructure/redis/location-update.js';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { restartRiderObservation } from '../../infrastructure/redis/rider-presence.js';
import { AppError } from '../../shared/errors/app-error.js';
import { isDependencyUnavailable, rethrowMappedError } from '../../shared/errors/map-error.js';
import { getLogger } from '../../shared/observability/logger.js';
import { isRiderLocationFresh } from './freshness.js';
import type { UpdateLocationRequest } from './location.schema.js';

export type LocationAcceptedDto = {
  accepted: true;
  received_at: string;
  sequence: number;
};

const MAX_CACHED_RIDERS = 10_000;
/** Riders recently seen active in PostgreSQL, with the time until which that is trusted. */
const activeUntilMs = new Map<string, number>();

function rememberActive(riderId: string, cacheSeconds: number): void {
  if (cacheSeconds <= 0) {
    return;
  }
  if (activeUntilMs.size >= MAX_CACHED_RIDERS) {
    activeUntilMs.clear();
  }
  activeUntilMs.set(riderId, Date.now() + cacheSeconds * 1000);
}

async function assertActiveRider(
  prisma: PrismaClient,
  riderId: string,
  cacheSeconds: number,
): Promise<void> {
  if (cacheSeconds > 0 && (activeUntilMs.get(riderId) ?? 0) > Date.now()) {
    return;
  }
  const rider = await prisma.rider.findUnique({
    where: { userId: riderId, isActive: true, user: { isActive: true } },
    select: { userId: true },
  });
  if (!rider) {
    throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
  }
  rememberActive(riderId, cacheSeconds);
}

export async function updateRiderLocation(
  prisma: PrismaClient,
  redis: Redis,
  riderId: string,
  request: UpdateLocationRequest,
  options: {
    statusCacheSeconds: number;
    offlineSeconds?: number;
    /** Called for the first ping after the rider was offline. */
    onOnline?: () => void;
  } = { statusCacheSeconds: 0 },
): Promise<LocationAcceptedDto> {
  try {
    await assertActiveRider(prisma, riderId, options.statusCacheSeconds);
  } catch (error: unknown) {
    if (isDependencyUnavailable(error)) {
      await connectRedis(redis)
        .then(() => restartRiderObservation(redis))
        .catch((redisError: unknown) => {
          // Redis is down as well, and then the observation has a gap of its own.
          getLogger().warn({ err: redisError }, 'Rider observation could not be restarted');
        });
    }
    rethrowMappedError(error, {
      operation: 'rider.location.lookup',
      unavailableMessage: 'Location update is temporarily unavailable.',
    });
  }

  try {
    await connectRedis(redis);
    const result = await applyLocationUpdate(redis, {
      riderId,
      lat: request.lat,
      lng: request.lng,
      sequence: request.sequence,
    });
    if (!result.accepted) {
      throw new AppError(
        409,
        'STALE_LOCATION_UPDATE',
        'A newer or duplicate location sequence was already accepted.',
      );
    }
    if (
      result.previousSeenMs === null ||
      !isRiderLocationFresh(result.previousSeenMs, result.receivedAtMs, options.offlineSeconds)
    ) {
      options.onOnline?.();
    }
    return {
      accepted: true,
      received_at: new Date(result.receivedAtMs).toISOString(),
      sequence: request.sequence,
    };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'rider.location.update',
      unavailableMessage: 'Location update is temporarily unavailable.',
    });
  }
}
