import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import { uuidText } from '../../shared/validation/text.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';

const restaurantIdSchema = uuidText();

export function createMenuRouter(prisma: PrismaClient): Router {
  const router = Router();

  router.get(
    '/:restaurantId/menu',
    asyncHandler(async (req, res) => {
      const restaurantId = restaurantIdSchema.parse(req.params.restaurantId);
      try {
        const restaurant = await prisma.restaurant.findUnique({
          where: { userId: restaurantId, isActive: true, user: { isActive: true } },
          select: { userId: true },
        });

        if (!restaurant) {
          throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
        }

        const items = await prisma.menuItem.findMany({
          where: { restaurantId, isAvailable: true },
          orderBy: { name: 'asc' },
          select: { id: true, name: true, pricePaise: true },
        });

        res.status(200).json({
          items: items.map((item) => ({
            id: item.id,
            name: item.name,
            price: item.pricePaise,
            currency: 'INR',
          })),
        });
      } catch (error: unknown) {
        rethrowMappedError(error, {
          operation: 'menu.read',
          unavailableMessage: 'Menu read is temporarily unavailable.',
        });
      }
    }),
  );

  return router;
}
