export const openApiDocument = {
  openapi: '3.0.3',
  info: {
    title: 'Tomato Backend API',
    version: '0.1.0',
    description: 'Tomato food-delivery modular monolith.',
  },
  servers: [{ url: '/' }],
  paths: {
    '/health/live': {
      get: { summary: 'Liveness', responses: { '200': { description: 'Process is alive' } } },
    },
    '/health/ready': {
      get: {
        summary: 'Readiness',
        responses: {
          '200': { description: 'Dependencies are available' },
          '503': { description: 'A required dependency is unavailable' },
        },
      },
    },
    '/api/eval/actors': {
      post: {
        summary: 'Create evaluator actors',
        responses: {
          '200': { description: 'Actors created' },
          '404': { description: 'Hook disabled' },
        },
      },
    },
    '/api/restaurants/{restaurantId}/menu': {
      get: {
        summary: 'Read restaurant menu',
        responses: { '200': { description: 'Active items' } },
      },
    },
    '/api/orders': {
      post: { summary: 'Create order', responses: { '200': { description: 'Order created' } } },
    },
    '/api/orders/{id}': {
      get: { summary: 'Read order', responses: { '200': { description: 'Order' } } },
    },
    '/api/orders/{id}/status': {
      post: {
        summary: 'Update order status',
        responses: { '200': { description: 'Updated order' } },
      },
    },
    '/api/orders/{id}/track': {
      get: {
        summary: 'Track order over SSE',
        responses: { '200': { description: 'Event stream' } },
      },
    },
    '/api/payments/webhook': {
      post: {
        summary: 'Payment webhook',
        responses: { '200': { description: 'Payment recorded' } },
      },
    },
    '/api/riders/{id}/location': {
      post: { summary: 'Rider location ping', responses: { '200': { description: 'Accepted' } } },
    },
    '/api/riders/{id}/offers': {
      get: {
        summary: 'List rider offers',
        responses: { '200': { description: 'Pending offers' } },
      },
    },
    '/api/riders/{id}/offers/{offerId}/accept': {
      post: { summary: 'Accept offer', responses: { '200': { description: 'Assigned' } } },
    },
    '/api/riders/{id}/offers/{offerId}/reject': {
      post: { summary: 'Reject offer', responses: { '200': { description: 'Rejected' } } },
    },
    '/api/support/ask': {
      post: { summary: 'Ask support', responses: { '200': { description: 'Grounded answer' } } },
    },
    '/api/ops/delays': {
      get: {
        summary: 'List delay assessments',
        responses: { '200': { description: 'Assessments' } },
      },
    },
  },
} as const;

export function openApiDocsHtml(): string {
  return `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <title>Tomato API docs</title>
  </head>
  <body>
    <h1>Tomato API docs</h1>
    <p>OpenAPI JSON is available at <a href="/openapi.json">/openapi.json</a>.</p>
    <ul>
      ${Object.keys(openApiDocument.paths)
        .map((path) => `<li>${path}</li>`)
        .join('')}
    </ul>
  </body>
</html>`;
}
