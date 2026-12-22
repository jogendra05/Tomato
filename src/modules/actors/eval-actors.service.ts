import type { PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { signAccessToken } from '../../shared/auth/jwt.js';
import { AppError } from '../../shared/errors/app-error.js';
import type { EvalActorsRequest, EvalActorsResponse } from './eval-actors.schema.js';

const DEMO_MENU_ITEMS = [
  { name: 'Demo Veg Meal', pricePaise: 19900 },
  { name: 'Demo Snack', pricePaise: 9900 },
] as const;

function restaurantCoordinate(
  near: { lat: number; lng: number },
  index: number,
): { lat: number; lng: number } {
  return {
    lat: near.lat + index * 0.001,
    lng: near.lng + index * 0.001,
  };
}

export async function createEvalActors(
  prisma: PrismaClient,
  env: Env,
  request: EvalActorsRequest,
): Promise<EvalActorsResponse> {
  try {
    const created = await prisma.$transaction(async (tx) => {
      const riders: Array<{ id: string; capacity: number }> = [];
      const restaurants: Array<{ id: string }> = [];
      const customers: Array<{ id: string }> = [];

      for (let index = 0; index < request.riders; index += 1) {
        const user = await tx.user.create({
          data: {
            role: 'RIDER',
            rider: {
              create: {
                capacity: request.rider_capacity,
              },
            },
          },
        });
        riders.push({ id: user.id, capacity: request.rider_capacity });
      }

      for (let index = 0; index < request.restaurants; index += 1) {
        const coordinate = restaurantCoordinate(request.near, index);
        const user = await tx.user.create({
          data: {
            role: 'RESTAURANT',
            restaurant: {
              create: {
                name: `Eval Restaurant ${index + 1}`,
                lat: coordinate.lat,
                lng: coordinate.lng,
                menuItems: {
                  create: DEMO_MENU_ITEMS.map((item) => ({
                    name: item.name,
                    pricePaise: item.pricePaise,
                    isAvailable: true,
                  })),
                },
              },
            },
          },
        });
        restaurants.push({ id: user.id });
      }

      for (let index = 0; index < request.customers; index += 1) {
        const user = await tx.user.create({
          data: {
            role: 'CUSTOMER',
            customer: {
              create: {},
            },
          },
        });
        customers.push({ id: user.id });
      }

      return { riders, restaurants, customers };
    });

    const [riders, restaurants, customers] = await Promise.all([
      Promise.all(
        created.riders.map(async (rider) => ({
          id: rider.id,
          token: await signAccessToken(
            { userId: rider.id, role: 'RIDER' },
            env,
            env.EVAL_TOKEN_TTL_SECONDS,
          ),
          capacity: rider.capacity,
        })),
      ),
      Promise.all(
        created.restaurants.map(async (restaurant) => ({
          id: restaurant.id,
          token: await signAccessToken(
            { userId: restaurant.id, role: 'RESTAURANT' },
            env,
            env.EVAL_TOKEN_TTL_SECONDS,
          ),
        })),
      ),
      Promise.all(
        created.customers.map(async (customer) => ({
          id: customer.id,
          token: await signAccessToken(
            { userId: customer.id, role: 'CUSTOMER' },
            env,
            env.EVAL_TOKEN_TTL_SECONDS,
          ),
        })),
      ),
    ]);

    return { riders, restaurants, customers };
  } catch (error: unknown) {
    if (error instanceof AppError) {
      throw error;
    }
    throw new AppError(503, 'DEPENDENCY_UNAVAILABLE', 'Actor creation is temporarily unavailable.');
  }
}
