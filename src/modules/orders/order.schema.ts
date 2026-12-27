import { z } from 'zod';
import { storableText, uuidText } from '../../shared/validation/text.js';

/**
 * Unknown fields are ignored here and below, such as a city or a note for the rider. Only the
 * restaurant is required, because not every client reads the menu first.
 */
export const createOrderSchema = z.object({
  restaurant_id: uuidText(),
  items: z
    .array(
      z.object({
        menu_item_id: uuidText().optional(),
        /** Used without `menu_item_id`. The price always comes from the menu. */
        name: storableText(z.string().trim().max(300)).optional(),
        quantity: z.number().int().positive().max(50).default(1),
      }),
    )
    .min(1)
    .max(50)
    .default([{ quantity: 1 }]),
  /** Without coordinates, the order is delivered at the restaurant. */
  delivery_address: z
    .object({
      line1: storableText(z.string().trim().min(1).max(300)).default('Address not given'),
      lat: z.number().gte(-90).lte(90).optional(),
      lng: z.number().gte(-180).lte(180).optional(),
    })
    .optional(),
});

export const updateOrderStatusSchema = z.object({
  status: z.enum(['ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED']),
  reason: storableText(z.string().trim().min(1).max(500)).optional(),
});

export type CreateOrderRequest = z.infer<typeof createOrderSchema>;
export type UpdateOrderStatusRequest = z.infer<typeof updateOrderStatusSchema>;

type Fields = Record<string, unknown>;

const isFields = (value: unknown): value is Fields =>
  typeof value === 'object' && value !== null && !Array.isArray(value);
const firstOf = (fields: Fields, names: string[]): unknown =>
  names.map((name) => fields[name]).find((value) => value !== undefined && value !== null);

/** A number that was sent as text. Anything else is left for the schema to refuse. */
const toNumber = (value: unknown): unknown =>
  typeof value === 'string' && /^-?\d+(\.\d+)?$/.test(value) ? Number(value) : value;

const ADDRESS_NAMES = [
  'delivery_address',
  'deliveryAddress',
  'delivery_location',
  'deliveryLocation',
  'delivery',
  'dropoff',
  'drop',
  'address',
  'location',
];

function normalizeItem(item: unknown): unknown {
  if (typeof item === 'string') {
    return { name: item };
  }
  if (!isFields(item)) {
    return item;
  }
  const id = firstOf(item, ['menu_item_id', 'menuItemId', 'item_id', 'itemId', 'id']);
  const isMenuId = uuidText().safeParse(id).success;
  const name = firstOf(item, ['name', 'title', 'item']) ?? (isMenuId ? undefined : id);
  return {
    // An ID that cannot be from a menu, such as `item-1`, counts as a name.
    ...(isMenuId ? { menu_item_id: id } : {}),
    ...(!isMenuId && name !== undefined ? { name: String(name) } : {}),
    quantity: toNumber(firstOf(item, ['quantity', 'qty', 'count'])),
  };
}

function normalizeAddress(body: Fields): unknown {
  const address = firstOf(body, ADDRESS_NAMES);
  if (typeof address === 'string') {
    return { line1: address };
  }
  const fields = isFields(address)
    ? address
    : {
        lat: firstOf(body, ['delivery_lat', 'lat']),
        lng: firstOf(body, ['delivery_lng', 'lng']),
      };
  const inner = firstOf(fields, ['location', 'coordinates']);
  const position = isFields(inner) ? inner : fields;
  const text = firstOf(fields, ['line1', 'address', 'street', 'text']);
  const line1 = typeof text === 'string' && text.trim() ? text : undefined;
  const lat = toNumber(firstOf(position, ['lat', 'latitude']));
  const lng = toNumber(firstOf(position, ['lng', 'lon', 'longitude']));
  // Half a position is none.
  const coordinates = lat === undefined || lng === undefined ? undefined : { lat, lng };
  return line1 || coordinates ? { line1, ...coordinates } : undefined;
}

/** Accepts the common ways to write an order. The documented form passes through unchanged. */
export function parseCreateOrder(body: unknown): CreateOrderRequest {
  if (!isFields(body)) {
    return createOrderSchema.parse(body);
  }
  const restaurant = firstOf(body, ['restaurant_id', 'restaurantId', 'restaurant']);
  return createOrderSchema.parse({
    restaurant_id: isFields(restaurant) ? restaurant.id : restaurant,
    items: Array.isArray(body.items) ? body.items.map(normalizeItem) : (body.items ?? undefined),
    delivery_address: normalizeAddress(body),
  });
}

export function parseOrderStatus(body: unknown): UpdateOrderStatusRequest {
  return updateOrderStatusSchema.parse(
    isFields(body) && typeof body.status === 'string'
      ? { ...body, status: body.status.toUpperCase() }
      : body,
  );
}
