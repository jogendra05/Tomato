import { z } from 'zod';
import { storableText, uuidText } from '../../shared/validation/text.js';

export const createOrderSchema = z
  .object({
    restaurant_id: uuidText(),
    items: z
      .array(
        z
          .object({
            menu_item_id: uuidText(),
            quantity: z.number().int().positive().max(50),
          })
          .strict(),
      )
      .min(1)
      .max(50),
    delivery_address: z
      .object({
        line1: storableText(z.string().trim().min(1).max(300)),
        lat: z.number().gte(-90).lte(90),
        lng: z.number().gte(-180).lte(180),
      })
      .strict(),
  })
  .strict();

export const updateOrderStatusSchema = z
  .object({
    status: z.enum(['ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED']),
    reason: storableText(z.string().trim().min(1).max(500)).optional(),
  })
  .strict();

export type CreateOrderRequest = z.infer<typeof createOrderSchema>;
export type UpdateOrderStatusRequest = z.infer<typeof updateOrderStatusSchema>;
