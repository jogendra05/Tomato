import { DelayReasonCode, DispatchStatus, OrderStatus, PaymentStatus } from '@prisma/client';
import { z } from 'zod';
import { createEvalActorsRequestSchema } from '../modules/actors/eval-actors.schema.js';
import { loginSchema, signupSchema } from '../modules/auth/auth.schema.js';
import { createOrderSchema, updateOrderStatusSchema } from '../modules/orders/order.schema.js';
import { webhookSchema } from '../modules/payments/webhook.service.js';
import { updateLocationSchema } from '../modules/riders/location.schema.js';
import { askSchema } from '../modules/support/support.routes.js';
import { USER_ROLES } from '../shared/auth/types.js';

export type JsonSchema = Record<string, unknown>;

export type OpenApiParameter = {
  name: string;
  in: 'path' | 'query' | 'header';
  required: boolean;
  description?: string;
  schema: JsonSchema;
};

export type OpenApiResponse = {
  description: string;
  headers?: Record<string, { description: string; schema: JsonSchema }>;
  content?: Record<string, { schema: JsonSchema }>;
};

export type OpenApiOperation = {
  tags: string[];
  summary: string;
  description?: string;
  security: Array<Record<string, string[]>>;
  parameters?: OpenApiParameter[];
  requestBody?: { required: true; content: Record<string, { schema: JsonSchema }> };
  responses: Record<string, OpenApiResponse>;
};

export type OpenApiDocument = {
  openapi: string;
  info: { title: string; version: string; description: string };
  servers: Array<{ url: string }>;
  paths: Record<string, Partial<Record<'get' | 'post', OpenApiOperation>>>;
  components: {
    securitySchemes: Record<string, JsonSchema>;
    schemas: Record<string, JsonSchema>;
  };
};

const EVAL_DEFAULT_MAX_ACTORS = 500;

const ORDER_STATUSES = Object.values(OrderStatus);
const PAYMENT_STATUSES = Object.values(PaymentStatus);
const DISPATCH_STATUSES = Object.values(DispatchStatus);
const DELAY_CODES = Object.values(DelayReasonCode);

const uuid: JsonSchema = { type: 'string', format: 'uuid' };
const dateTime: JsonSchema = { type: 'string', format: 'date-time' };
const paise = (description: string): JsonSchema => ({
  type: 'integer',
  minimum: 0,
  description: `${description} Integer paise: 12500 means ₹125.00.`,
});
const nullable = (schema: JsonSchema): JsonSchema => ({ ...schema, nullable: true });
const ref = (name: string): JsonSchema => ({ $ref: `#/components/schemas/${name}` });
const array = (items: JsonSchema): JsonSchema => ({ type: 'array', items });

/** Every listed property is always present in the response. */
function object(properties: Record<string, JsonSchema>): JsonSchema {
  return { type: 'object', required: Object.keys(properties), properties };
}

/** Request schemas come from the validators the routes use, so they cannot drift. */
function requestSchema(schema: z.ZodType): JsonSchema {
  return z.toJSONSchema(schema, { target: 'openapi-3.0', io: 'input' }) as JsonSchema;
}

function json(schemaName: string): Record<string, { schema: JsonSchema }> {
  return { 'application/json': { schema: ref(schemaName) } };
}

const ERROR_DESCRIPTIONS: Record<number, string> = {
  400: 'Malformed JSON, URL encoding or signature header',
  401: 'Missing, invalid or expired credentials',
  403: 'Authenticated, but not allowed; also returned when a deactivated account creates or changes something',
  404: 'Resource not found',
  409: 'State conflict',
  413: 'Request body exceeds 100 KB',
  415: 'Unsupported charset or content encoding',
  422: 'Validation failed',
  429: 'Too many requests',
  503: 'A required dependency is unavailable; safe to retry',
};

function errors(
  statuses: number[],
  overrides: Record<number, string> = {},
): Record<string, OpenApiResponse> {
  return Object.fromEntries(
    statuses.map((status) => [
      String(status),
      {
        description: overrides[status] ?? ERROR_DESCRIPTIONS[status] ?? 'Error',
        ...(status === 429
          ? {
              headers: {
                'Retry-After': {
                  description: 'Seconds until the limit resets',
                  schema: { type: 'integer' },
                },
              },
            }
          : {}),
        content: json('Error'),
      },
    ]),
  );
}

function pathId(name: string, description: string): OpenApiParameter {
  return { name, in: 'path', required: true, description, schema: uuid };
}

const bearer = [{ bearerAuth: [] }];
const publicRoute: Array<Record<string, string[]>> = [];

export const openApiDocument: OpenApiDocument = {
  openapi: '3.0.3',
  info: {
    title: 'Tomato Backend API',
    version: '0.1.0',
    description:
      'Tomato food-delivery modular monolith. All money is integer paise in INR (12500 means ₹125.00). ' +
      'Timestamps are ISO-8601 UTC. Every error uses the Error schema, and every response carries an ' +
      'X-Request-Id header.',
  },
  servers: [{ url: '/' }],
  paths: {
    '/health/live': {
      get: {
        tags: ['Health'],
        summary: 'Liveness',
        security: publicRoute,
        responses: {
          '200': { description: 'Process is alive', content: json('Liveness') },
        },
      },
    },
    '/health': {
      get: {
        tags: ['Health'],
        summary: 'Readiness of PostgreSQL, Redis and Kafka',
        security: publicRoute,
        responses: {
          '200': { description: 'Dependencies are available', content: json('Readiness') },
          '503': {
            description: 'A required dependency is unavailable',
            content: json('Readiness'),
          },
        },
      },
    },
    '/api/eval/actors': {
      post: {
        tags: ['Evaluation'],
        summary: 'Create evaluator actors with tokens',
        description:
          'Available only when EVAL_ACTORS_ENABLED=true. Each count is limited by EVAL_MAX_ACTORS_PER_REQUEST (default 500). Restaurants are placed within 2 km of `near`.',
        security: publicRoute,
        requestBody: { required: true, content: json('CreateActorsRequest') },
        responses: {
          '200': { description: 'Actors created', content: json('CreateActorsResponse') },
          ...errors([400, 404, 413, 415, 422, 429, 503], { 404: 'EVAL_HOOK_DISABLED' }),
        },
      },
    },
    '/api/auth/signup': {
      post: {
        tags: ['Authentication'],
        summary: 'Create an account',
        description:
          'The email is not verified and the token works at once. A restaurant needs `lat` and `lng` and starts with two menu items. A rider may set `capacity` (default 2). Fields of another role are rejected. ADMIN accounts cannot sign up.',
        security: publicRoute,
        requestBody: { required: true, content: json('SignupRequest') },
        responses: {
          '201': { description: 'Account created', content: json('Session') },
          ...errors([400, 409, 413, 415, 422, 429, 503], { 409: 'EMAIL_TAKEN' }),
        },
      },
    },
    '/api/auth/login': {
      post: {
        tags: ['Authentication'],
        summary: 'Log in with email and password',
        description:
          'Shares its rate limit with sign-up: 120 requests per IP and minute by default.',
        security: publicRoute,
        requestBody: { required: true, content: json('LoginRequest') },
        responses: {
          '200': { description: 'Logged in', content: json('Session') },
          ...errors([400, 401, 413, 415, 422, 429, 503], {
            401: 'INVALID_CREDENTIALS: unknown email, wrong password or inactive account',
          }),
        },
      },
    },
    '/api/auth/me': {
      get: {
        tags: ['Authentication'],
        summary: 'Read the account of the token',
        description: 'Any role. Evaluation actors have no email and no name.',
        security: bearer,
        responses: {
          '200': { description: 'Current account', content: json('CurrentUser') },
          ...errors([401, 503], {
            401: 'Missing, invalid or expired token, or an account that is missing or inactive',
          }),
        },
      },
    },
    '/api/restaurants/{restaurantId}/menu': {
      get: {
        tags: ['Restaurants'],
        summary: 'Read available menu items',
        security: publicRoute,
        parameters: [pathId('restaurantId', 'Restaurant ID')],
        responses: {
          '200': { description: 'Available items', content: json('Menu') },
          ...errors([400, 404, 422, 503]),
        },
      },
    },
    '/api/orders': {
      post: {
        tags: ['Orders'],
        summary: 'Create an order',
        description:
          'Role: CUSTOMER. Prices come from the stored menu. Repeating the same key and body returns the original order.',
        security: bearer,
        parameters: [
          {
            name: 'Idempotency-Key',
            in: 'header',
            required: true,
            description: 'Unique per customer and order',
            schema: { type: 'string', minLength: 1, maxLength: 128 },
          },
        ],
        requestBody: { required: true, content: json('CreateOrderRequest') },
        responses: {
          '200': { description: 'Created, or the original order', content: json('Order') },
          ...errors([400, 401, 403, 404, 413, 415, 422, 503]),
          ...errors([409], { 409: 'IDEMPOTENCY_KEY_REUSED: same key with a different body' }),
        },
      },
    },
    '/api/orders/{id}': {
      get: {
        tags: ['Orders'],
        summary: 'Read an order',
        description: 'Owning customer, owning restaurant, assigned rider, or ADMIN.',
        security: bearer,
        parameters: [pathId('id', 'Order ID')],
        responses: {
          '200': { description: 'Order', content: json('Order') },
          ...errors([400, 401, 403, 404, 422, 503]),
        },
      },
    },
    '/api/orders/{id}/status': {
      post: {
        tags: ['Orders'],
        summary: 'Move an order through its lifecycle',
        description:
          'PLACED → ACCEPTED (restaurant, payment required) → READY (restaurant, queues dispatch) → PICKED_UP → DELIVERED (assigned rider). ' +
          'CANCELLED: customer or ADMIN from PLACED; restaurant or ADMIN from ACCEPTED or READY. A reason is required except when a customer cancels. ' +
          'A paid order must be accepted within the acceptance time, 5 minutes by default. ' +
          'Repeating the current status changes nothing.',
        security: bearer,
        parameters: [pathId('id', 'Order ID')],
        requestBody: { required: true, content: json('UpdateOrderStatusRequest') },
        responses: {
          '200': { description: 'Updated order', content: json('Order') },
          ...errors([400, 401, 403, 404, 413, 415, 422, 503]),
          ...errors([409], {
            409: 'INVALID_ORDER_TRANSITION, PAYMENT_REQUIRED or ACCEPTANCE_DEADLINE_PASSED',
          }),
        },
      },
    },
    '/api/orders/{id}/track': {
      get: {
        tags: ['Tracking'],
        summary: 'Track an order over server-sent events',
        description:
          'Same access as reading the order. Sends one `snapshot`, then `location`, `status` and `eta` events, plus heartbeat comments. The stream ends when the order is delivered or cancelled, when the caller loses access, and when the token expires. Finished orders have no rider location. Send the JWT in the Authorization header, never in the URL.',
        security: bearer,
        parameters: [pathId('id', 'Order ID')],
        responses: {
          '200': {
            description: 'Event stream. The data of the first event is a TrackingSnapshot.',
            content: { 'text/event-stream': { schema: ref('TrackingSnapshot') } },
          },
          ...errors([400, 401, 403, 404, 422, 503]),
        },
      },
    },
    '/api/payments/webhook': {
      post: {
        tags: ['Payments'],
        summary: 'Record a payment success',
        description:
          'Authenticated by signature, not JWT. The signature is HMAC-SHA256(WEBHOOK_SECRET, "<t>.<raw body>"). ' +
          'Send Content-Type: application/json. Unknown fields are rejected. The amount must equal the order total in paise.',
        security: [{ webhookSignature: [] }],
        requestBody: { required: true, content: json('PaymentWebhookRequest') },
        responses: {
          '200': { description: 'Payment recorded', content: json('PaymentWebhookResponse') },
          ...errors([400, 401, 404, 413, 415, 422, 429, 503], {
            401: 'Wrong signature, or timestamp outside the tolerance',
          }),
          ...errors([409], { 409: 'WEBHOOK_REPLAYED or AMOUNT_MISMATCH' }),
        },
      },
    },
    '/api/riders/{id}/location': {
      post: {
        tags: ['Riders'],
        summary: 'Send a location ping',
        description:
          'Role: RIDER, own ID only. `sequence` is optional: if sent, it must increase with every ping, otherwise pings count in the order in which they arrive. Other fields are ignored. A deactivated rider gets 404.',
        security: bearer,
        parameters: [pathId('id', 'Rider ID')],
        requestBody: { required: true, content: json('UpdateLocationRequest') },
        responses: {
          '200': { description: 'Accepted', content: json('LocationAccepted') },
          ...errors([400, 401, 403, 404, 413, 415, 422, 503]),
          ...errors([409], { 409: 'STALE_LOCATION_UPDATE' }),
        },
      },
    },
    '/api/riders/{id}/offers': {
      get: {
        tags: ['Riders'],
        summary: 'List offers to answer',
        description:
          'Role: RIDER, own ID only. Two orders on one route may be offered together, as two entries. Each is answered on its own and stays listed until it is answered or expires.',
        security: bearer,
        parameters: [pathId('id', 'Rider ID')],
        responses: {
          '200': { description: 'Pending offers', content: json('OfferList') },
          ...errors([400, 401, 403, 422, 503]),
        },
      },
    },
    '/api/riders/{id}/offers/{offerId}/accept': {
      post: {
        tags: ['Riders'],
        summary: 'Accept an offer',
        description:
          'Role: RIDER, own ID only. Repeating a successful accept is safe. For two orders offered together, only the accepted one is assigned; the other can still be accepted until it expires.',
        security: bearer,
        parameters: [pathId('id', 'Rider ID'), pathId('offerId', 'Offer ID')],
        responses: {
          '200': { description: 'Assigned', content: json('OfferAccepted') },
          ...errors([400, 401, 403, 422, 503]),
          ...errors([409], { 409: 'OFFER_NOT_AVAILABLE' }),
        },
      },
    },
    '/api/riders/{id}/offers/{offerId}/reject': {
      post: {
        tags: ['Riders'],
        summary: 'Reject an offer',
        description:
          'Role: RIDER, own ID only. For two orders offered together, only this one is given back.',
        security: bearer,
        parameters: [pathId('id', 'Rider ID'), pathId('offerId', 'Offer ID')],
        responses: {
          '200': { description: 'Rejected', content: json('OfferRejected') },
          ...errors([400, 401, 403, 422, 503]),
          ...errors([409], { 409: 'OFFER_NOT_AVAILABLE' }),
        },
      },
    },
    '/api/support/ask': {
      post: {
        tags: ['Support'],
        summary: 'Ask about an order',
        description: 'Role: CUSTOMER for their own order, or ADMIN. Facts come from stored data.',
        security: bearer,
        requestBody: { required: true, content: json('SupportQuestion') },
        responses: {
          '200': { description: 'Grounded answer', content: json('SupportAnswer') },
          '429': {
            description:
              'RATE_LIMITED: too many questions from this user. SUPPORT_BUSY: too many model answers in progress',
            headers: {
              'Retry-After': {
                description: 'Seconds until the limit resets. Sent with RATE_LIMITED.',
                schema: { type: 'integer' },
              },
            },
            content: json('Error'),
          },
          ...errors([400, 401, 403, 404, 413, 415, 422, 503]),
        },
      },
    },
    '/api/ops/delays': {
      get: {
        tags: ['Operations'],
        summary: 'List delay assessments',
        description: 'Role: ADMIN.',
        security: bearer,
        parameters: [
          {
            name: 'reason_code',
            in: 'query',
            required: false,
            schema: { type: 'string', enum: DELAY_CODES },
          },
          { name: 'from', in: 'query', required: false, schema: dateTime },
          { name: 'to', in: 'query', required: false, schema: dateTime },
          {
            name: 'page',
            in: 'query',
            required: false,
            schema: { type: 'integer', minimum: 1, default: 1 },
          },
          {
            name: 'page_size',
            in: 'query',
            required: false,
            schema: { type: 'integer', minimum: 1, maximum: 100, default: 20 },
          },
        ],
        responses: {
          '200': { description: 'Assessments', content: json('DelayList') },
          ...errors([401, 403, 422, 503]),
        },
      },
    },
  },
  components: {
    securitySchemes: {
      bearerAuth: { type: 'http', scheme: 'bearer', bearerFormat: 'JWT' },
      webhookSignature: {
        type: 'apiKey',
        in: 'header',
        name: 'X-Signature',
        description: 't=<unix seconds>,v1=<64 hex characters>',
      },
    },
    schemas: {
      Error: object({
        error: object({
          code: { type: 'string', example: 'INVALID_ORDER_TRANSITION' },
          message: { type: 'string' },
          details: array({}),
        }),
        request_id: { type: 'string' },
      }),
      Liveness: object({ status: { type: 'string', enum: ['ok'] } }),
      Readiness: object({
        status: { type: 'string', enum: ['ready', 'unavailable'] },
        checks: object(
          Object.fromEntries(
            ['postgres', 'redis', 'kafka'].map((name) => [
              name,
              { type: 'string', enum: ['up', 'down', 'skipped'] },
            ]),
          ),
        ),
      }),
      CreateActorsRequest: requestSchema(createEvalActorsRequestSchema(EVAL_DEFAULT_MAX_ACTORS)),
      CreateActorsResponse: object({
        riders: array(
          object({ id: uuid, token: { type: 'string' }, capacity: { type: 'integer' } }),
        ),
        restaurants: array(object({ id: uuid, token: { type: 'string' } })),
        customers: array(object({ id: uuid, token: { type: 'string' } })),
      }),
      SignupRequest: requestSchema(signupSchema),
      LoginRequest: requestSchema(loginSchema),
      User: object({
        id: uuid,
        email: nullable({ type: 'string' }),
        role: { type: 'string', enum: [...USER_ROLES] },
        name: nullable({ type: 'string' }),
      }),
      Session: object({ token: { type: 'string' }, user: ref('User') }),
      CurrentUser: object({ user: ref('User') }),
      Menu: object({
        items: array(
          object({
            id: uuid,
            name: { type: 'string' },
            price: paise('Unit price.'),
            currency: { type: 'string', enum: ['INR'] },
          }),
        ),
      }),
      CreateOrderRequest: requestSchema(createOrderSchema),
      UpdateOrderStatusRequest: requestSchema(updateOrderStatusSchema),
      Order: object({
        id: uuid,
        status: { type: 'string', enum: ORDER_STATUSES },
        total: paise('Order total.'),
        currency: { type: 'string', enum: ['INR'] },
        payment_status: { type: 'string', enum: PAYMENT_STATUSES },
        dispatch_status: {
          type: 'string',
          enum: DISPATCH_STATUSES,
          description:
            'EXHAUSTED: every automatic search for a rider failed and an operator must act. Returns to NOT_QUEUED when the order is cancelled.',
        },
        refund_required: {
          type: 'boolean',
          description:
            'True when a paid order was cancelled or not accepted in time. It flags a manual refund; no refund is issued by this API.',
        },
        assigned_rider_id: nullable(uuid),
        eta_minutes: nullable({
          type: 'integer',
          description: 'Straight-line estimate. Null without an assigned rider and fresh location.',
        }),
        estimated_delivery_at: nullable(dateTime),
        restaurant_id: uuid,
        customer_id: uuid,
        items: array(
          object({
            menu_item_id: uuid,
            name: { type: 'string' },
            quantity: { type: 'integer', minimum: 1 },
            unit_price: paise('Price when ordered.'),
            line_total: paise('unit_price × quantity.'),
          }),
        ),
      }),
      PaymentWebhookRequest: requestSchema(webhookSchema),
      PaymentWebhookResponse: object({ received: { type: 'boolean', enum: [true] } }),
      UpdateLocationRequest: requestSchema(updateLocationSchema),
      LocationAccepted: object({
        accepted: { type: 'boolean', enum: [true] },
        received_at: dateTime,
        sequence: { type: 'integer' },
      }),
      OfferList: object({ offers: array(object({ offer_id: uuid, order_id: uuid })) }),
      OfferAccepted: object({
        order_id: uuid,
        offer_id: uuid,
        status: { type: 'string', enum: ['ASSIGNED'] },
      }),
      OfferRejected: object({
        offer_id: uuid,
        status: { type: 'string', enum: ['REJECTED'] },
      }),
      TrackingSnapshot: object({
        order_id: uuid,
        status: { type: 'string', enum: ORDER_STATUSES },
        dispatch_status: { type: 'string', enum: DISPATCH_STATUSES },
        assigned_rider_id: nullable(uuid),
        rider_location: nullable(
          object({ lat: { type: 'number' }, lng: { type: 'number' }, received_at: dateTime }),
        ),
        location_fresh: { type: 'boolean' },
        last_seen_age_seconds: nullable({ type: 'integer' }),
        eta_minutes: nullable({ type: 'integer' }),
        estimated_delivery_at: nullable(dateTime),
      }),
      SupportQuestion: requestSchema(askSchema),
      SupportAnswer: object({
        order_id: uuid,
        answer: { type: 'string' },
        facts: object({
          status: { type: 'string', enum: ORDER_STATUSES },
          payment_status: { type: 'string', enum: PAYMENT_STATUSES },
          assigned_rider_id: nullable(uuid),
          rider_location: nullable(
            object({ lat: { type: 'number' }, lng: { type: 'number' }, received_at: dateTime }),
          ),
          last_seen_age_seconds: nullable({ type: 'integer' }),
          location_fresh: { type: 'boolean' },
          eta_minutes: nullable({ type: 'integer' }),
        }),
        delay: object({
          reason_code: { type: 'string', enum: DELAY_CODES },
          summary: { type: 'string' },
          evidence: array({ type: 'string' }),
        }),
      }),
      DelayList: object({
        items: array(
          object({
            id: uuid,
            order_id: uuid,
            reason_code: { type: 'string', enum: DELAY_CODES },
            evidence: array({ type: 'string' }),
            confidence: { type: 'number', minimum: 0, maximum: 1 },
            assessed_at: dateTime,
          }),
        ),
        page: { type: 'integer' },
        page_size: { type: 'integer' },
      }),
    },
  },
};
