import { randomUUID } from 'node:crypto';
import type { Prisma, PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { signAccessToken } from '../../shared/auth/jwt.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import {
  REDIS_GEO_MAX_LATITUDE,
  REDIS_GEO_MIN_LATITUDE,
  wrapLongitude,
} from '../../shared/geo/coordinates.js';
import type { EvalActorsRequest, EvalActorsResponse } from './eval-actors.schema.js';

const DEMO_MENU_ITEMS = [
  { name: 'Demo Veg Meal', pricePaise: 19900 },
  { name: 'Demo Snack', pricePaise: 9900 },
] as const;

// Well inside the default 5 km dispatch radius, so riders placed at `near` can serve every restaurant.
const RESTAURANT_MAX_RADIUS_KM = 2;
const SPIRAL_CAPACITY = 500;
const GOLDEN_ANGLE_RADIANS = Math.PI * (3 - Math.sqrt(5));
const KM_PER_DEGREE_LATITUDE = 111.32;

const EVAL_ACTORS_TRANSACTION_TIMEOUT_MS = 15_000;
const EVAL_ACTORS_TRANSACTION_MAX_WAIT_MS = 5_000;
const CREATE_MANY_CHUNK_SIZE = 250;

export function restaurantCoordinate(
  near: { lat: number; lng: number },
  index: number,
): { lat: number; lng: number } {
  const originLat = Math.min(REDIS_GEO_MAX_LATITUDE, Math.max(REDIS_GEO_MIN_LATITUDE, near.lat));
  // Golden-angle spiral: distinct points spread evenly inside a fixed radius for any batch size.
  const radiusKm = RESTAURANT_MAX_RADIUS_KM * Math.sqrt(Math.min(1, index / SPIRAL_CAPACITY));
  const angle = index * GOLDEN_ANGLE_RADIANS;
  let lat = originLat + (radiusKm * Math.cos(angle)) / KM_PER_DEGREE_LATITUDE;
  if (lat > REDIS_GEO_MAX_LATITUDE) {
    lat = REDIS_GEO_MAX_LATITUDE - (lat - REDIS_GEO_MAX_LATITUDE);
  }
  if (lat < REDIS_GEO_MIN_LATITUDE) {
    lat = REDIS_GEO_MIN_LATITUDE + (REDIS_GEO_MIN_LATITUDE - lat);
  }
  lat = Math.min(REDIS_GEO_MAX_LATITUDE, Math.max(REDIS_GEO_MIN_LATITUDE, lat));

  return {
    lat,
    lng: wrapLongitude(
      near.lng +
        (radiusKm * Math.sin(angle)) /
          (KM_PER_DEGREE_LATITUDE * Math.cos((originLat * Math.PI) / 180)),
    ),
  };
}

async function createManyInChunks<T>(
  rows: T[],
  insert: (chunk: T[]) => Promise<unknown>,
): Promise<void> {
  for (let offset = 0; offset < rows.length; offset += CREATE_MANY_CHUNK_SIZE) {
    await insert(rows.slice(offset, offset + CREATE_MANY_CHUNK_SIZE));
  }
}

export async function createEvalActors(
  prisma: PrismaClient,
  env: Env,
  request: EvalActorsRequest,
): Promise<EvalActorsResponse> {
  try {
    const riderIds = Array.from({ length: request.riders }, () => randomUUID());
    const restaurantIds = Array.from({ length: request.restaurants }, () => randomUUID());
    const customerIds = Array.from({ length: request.customers }, () => randomUUID());

    const users: Prisma.UserCreateManyInput[] = [
      ...riderIds.map((id) => ({ id, role: 'RIDER' as const })),
      ...restaurantIds.map((id) => ({ id, role: 'RESTAURANT' as const })),
      ...customerIds.map((id) => ({ id, role: 'CUSTOMER' as const })),
    ];
    const riders: Prisma.RiderCreateManyInput[] = riderIds.map((userId) => ({
      userId,
      capacity: request.rider_capacity,
    }));
    const restaurants: Prisma.RestaurantCreateManyInput[] = restaurantIds.map((userId, index) => {
      const coordinate = restaurantCoordinate(request.near, index);
      return {
        userId,
        name: `Eval Restaurant ${index + 1}`,
        lat: coordinate.lat,
        lng: coordinate.lng,
      };
    });
    const customers: Prisma.CustomerCreateManyInput[] = customerIds.map((userId) => ({ userId }));
    const menuItems: Prisma.MenuItemCreateManyInput[] = restaurantIds.flatMap((restaurantId) =>
      DEMO_MENU_ITEMS.map((item) => ({
        restaurantId,
        name: item.name,
        pricePaise: item.pricePaise,
        isAvailable: true,
      })),
    );

    await prisma.$transaction(
      async (tx) => {
        await createManyInChunks(users, (chunk) => tx.user.createMany({ data: chunk }));
        await createManyInChunks(riders, (chunk) => tx.rider.createMany({ data: chunk }));
        await createManyInChunks(restaurants, (chunk) => tx.restaurant.createMany({ data: chunk }));
        await createManyInChunks(customers, (chunk) => tx.customer.createMany({ data: chunk }));
        await createManyInChunks(menuItems, (chunk) => tx.menuItem.createMany({ data: chunk }));
      },
      {
        timeout: EVAL_ACTORS_TRANSACTION_TIMEOUT_MS,
        maxWait: EVAL_ACTORS_TRANSACTION_MAX_WAIT_MS,
      },
    );

    const [signedRiders, signedRestaurants, signedCustomers] = await Promise.all([
      Promise.all(
        riderIds.map(async (id) => ({
          id,
          token: await signAccessToken(
            { userId: id, role: 'RIDER' },
            env,
            env.EVAL_TOKEN_TTL_SECONDS,
          ),
          capacity: request.rider_capacity,
        })),
      ),
      Promise.all(
        restaurantIds.map(async (id) => ({
          id,
          token: await signAccessToken(
            { userId: id, role: 'RESTAURANT' },
            env,
            env.EVAL_TOKEN_TTL_SECONDS,
          ),
        })),
      ),
      Promise.all(
        customerIds.map(async (id) => ({
          id,
          token: await signAccessToken(
            { userId: id, role: 'CUSTOMER' },
            env,
            env.EVAL_TOKEN_TTL_SECONDS,
          ),
        })),
      ),
    ]);

    return {
      riders: signedRiders,
      restaurants: signedRestaurants,
      customers: signedCustomers,
    };
  } catch (error: unknown) {
    if (error instanceof AppError) {
      throw error;
    }
    rethrowMappedError(error, {
      operation: 'eval.actors.create',
      unavailableMessage: 'Actor creation is temporarily unavailable.',
    });
  }
}
