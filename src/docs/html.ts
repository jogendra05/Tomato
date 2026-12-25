import type { JsonSchema, OpenApiDocument, OpenApiOperation } from './openapi.js';

function escapeHtml(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

function schemaLink(schema: JsonSchema | undefined): string {
  const reference = schema?.$ref;
  if (typeof reference !== 'string') {
    return '';
  }
  const name = escapeHtml(reference.slice(reference.lastIndexOf('/') + 1));
  return `<a href="#schema-${name}">${name}</a>`;
}

function contentLink(content: Record<string, { schema: JsonSchema }> | undefined): string {
  return Object.entries(content ?? {})
    .map(([type, media]) => `${schemaLink(media.schema)} <small>${escapeHtml(type)}</small>`)
    .join(', ');
}

function renderOperation(path: string, method: string, operation: OpenApiOperation): string {
  const auth = operation.security.flatMap((entry) => Object.keys(entry)).join(', ') || 'none';
  const parameters = (operation.parameters ?? [])
    .map(
      (parameter) =>
        `<li><code>${escapeHtml(parameter.name)}</code> (${parameter.in}${parameter.required ? ', required' : ''}) ${escapeHtml(parameter.description ?? '')}</li>`,
    )
    .join('');
  const responses = Object.entries(operation.responses)
    .map(
      ([status, response]) =>
        `<tr><td>${status}</td><td>${escapeHtml(response.description)}</td><td>${contentLink(response.content)}</td></tr>`,
    )
    .join('');

  return `<section>
<h3><code>${method.toUpperCase()} ${escapeHtml(path)}</code></h3>
<p><strong>${escapeHtml(operation.summary)}</strong>. Authentication: ${escapeHtml(auth)}.</p>
${operation.description ? `<p>${escapeHtml(operation.description)}</p>` : ''}
${parameters ? `<ul>${parameters}</ul>` : ''}
${operation.requestBody ? `<p>Request body: ${contentLink(operation.requestBody.content)}</p>` : ''}
<table><tr><th>Status</th><th>Meaning</th><th>Body</th></tr>${responses}</table>
</section>`;
}

/** Static page rendered from the OpenAPI document. It needs no scripts, so the strict CSP stays. */
export function openApiDocsHtml(document: OpenApiDocument): string {
  const operations = Object.entries(document.paths)
    .flatMap(([path, methods]) =>
      Object.entries(methods).map(([method, operation]) =>
        renderOperation(path, method, operation),
      ),
    )
    .join('\n');
  const security = Object.entries(document.components.securitySchemes)
    .map(
      ([name, scheme]) =>
        `<li><code>${escapeHtml(name)}</code><pre>${escapeHtml(JSON.stringify(scheme, null, 2))}</pre></li>`,
    )
    .join('');
  const schemas = Object.entries(document.components.schemas)
    .map(
      ([name, schema]) =>
        `<details id="schema-${escapeHtml(name)}" open><summary>${escapeHtml(name)}</summary><pre>${escapeHtml(JSON.stringify(schema, null, 2))}</pre></details>`,
    )
    .join('\n');

  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Tomato API docs</title>
<style>
body { font: 16px/1.5 system-ui, sans-serif; max-width: 60rem; margin: 2rem auto; padding: 0 1rem; }
section { border-top: 1px solid #ccc; }
table { border-collapse: collapse; width: 100%; }
th, td { border: 1px solid #ddd; padding: 0.3rem 0.5rem; text-align: left; vertical-align: top; }
pre { background: #f5f5f5; padding: 0.75rem; overflow-x: auto; }
</style>
</head>
<body>
<h1>Tomato API docs</h1>
<p>${escapeHtml(document.info.description)}</p>
<p>Machine-readable contract: <a href="/openapi.json">/openapi.json</a>.</p>
<h2>Authentication</h2>
<ul>${security}</ul>
<h2>Operations</h2>
${operations}
<h2>Schemas</h2>
${schemas}
</body>
</html>`;
}
