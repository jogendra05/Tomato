import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { applyLocationUpdate } from '../../infrastructure/redis/location-update.js';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import type { UpdateLocationRequest } from './location.schema.js';

export type LocationAcceptedDto = {
  accepted: true;
  received_at: string;
  sequence: number;
};

export async function updateRiderLocation(
  prisma: PrismaClient,
  redis: Redis,
  riderId: string,
  request: UpdateLocationRequest,
): Promise<LocationAcceptedDto> {
  try {
    const rider = await prisma.rider.findUnique({
      where: { userId: riderId, isActive: true, user: { isActive: true } },
      select: { userId: true },
    });
    if (!rider) {
      throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
    }
  } catch (error: unknown) {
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
