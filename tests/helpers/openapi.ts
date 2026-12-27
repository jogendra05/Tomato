import type { JsonSchema } from '../../src/docs/openapi.js';

const FORMATS: Record<string, RegExp> = {
  uuid: /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
  'date-time': /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/,
};

const SUPPORTED_KEYWORDS = new Set([
  '$ref',
  'oneOf',
  'type',
  'format',
  'pattern',
  'enum',
  'nullable',
  'required',
  'properties',
  'additionalProperties',
  'items',
  'minItems',
  'maxItems',
  'minLength',
  'maxLength',
  'minimum',
  'maximum',
  'exclusiveMinimum',
  'description',
  'example',
  'default',
]);

function typeOf(value: unknown): string {
  if (value === null) {
    return 'null';
  }
  return Array.isArray(value) ? 'array' : typeof value;
}

/**
 * Checks a value against the OpenAPI 3.0 subset this project uses and returns the problems found.
 * Undocumented object properties count as problems, so responses cannot outgrow the contract.
 */
export function schemaProblems(
  schemas: Record<string, JsonSchema>,
  schema: JsonSchema,
  value: unknown,
  at = '$',
): string[] {
  const unsupported = Object.keys(schema).filter((keyword) => !SUPPORTED_KEYWORDS.has(keyword));
  if (unsupported.length > 0) {
    return [`${at}: validator does not support ${unsupported.join(', ')}`];
  }
  if (typeof schema.$ref === 'string') {
    const name = schema.$ref.replace('#/components/schemas/', '');
    const target = schemas[name];
    return target ? schemaProblems(schemas, target, value, at) : [`${at}: unknown $ref ${name}`];
  }
  if (Array.isArray(schema.oneOf)) {
    const matching = (schema.oneOf as JsonSchema[]).filter(
      (option) => schemaProblems(schemas, option, value, at).length === 0,
    );
    return matching.length === 1 ? [] : [`${at}: matches ${matching.length} oneOf schemas`];
  }
  if (value === null && schema.nullable === true) {
    return [];
  }

  const problems: string[] = [];
  const actual = typeOf(value);
  const expected = schema.type;
  const typeMatches =
    expected === undefined ||
    actual === expected ||
    (expected === 'integer' && Number.isInteger(value));
  if (!typeMatches) {
    return [`${at}: expected ${String(expected)}, got ${actual}`];
  }
  if (Array.isArray(schema.enum) && !schema.enum.includes(value)) {
    problems.push(`${at}: ${JSON.stringify(value)} is not in the enum`);
  }

  if (typeof value === 'number') {
    const minimum = schema.minimum as number | undefined;
    if (
      minimum !== undefined &&
      (value < minimum || (schema.exclusiveMinimum === true && value === minimum))
    ) {
      problems.push(`${at}: below the minimum`);
    }
    if (schema.maximum !== undefined && value > (schema.maximum as number)) {
      problems.push(`${at}: above the maximum`);
    }
  }
  if (typeof value === 'string') {
    const format = typeof schema.format === 'string' ? FORMATS[schema.format] : undefined;
    if (schema.format !== undefined && !format?.test(value)) {
      problems.push(`${at}: not a valid ${String(schema.format)}`);
    }
    if (typeof schema.pattern === 'string' && !new RegExp(schema.pattern).test(value)) {
      problems.push(`${at}: does not match the pattern`);
    }
    if (value.length < ((schema.minLength as number | undefined) ?? 0)) {
      problems.push(`${at}: too short`);
    }
    if (value.length > ((schema.maxLength as number | undefined) ?? Infinity)) {
      problems.push(`${at}: too long`);
    }
  }
  if (Array.isArray(value)) {
    if (value.length < ((schema.minItems as number | undefined) ?? 0)) {
      problems.push(`${at}: too few items`);
    }
    if (value.length > ((schema.maxItems as number | undefined) ?? Infinity)) {
      problems.push(`${at}: too many items`);
    }
    value.forEach((item, index) => {
      problems.push(
        ...schemaProblems(schemas, (schema.items ?? {}) as JsonSchema, item, `${at}[${index}]`),
      );
    });
  }
  // An object schema without properties is deliberately open.
  if (actual === 'object' && schema.properties !== undefined) {
    const record = value as Record<string, unknown>;
    const properties = schema.properties as Record<string, JsonSchema>;
    for (const name of (schema.required ?? []) as string[]) {
      if (!(name in record)) {
        problems.push(`${at}.${name}: missing`);
      }
    }
    for (const [name, child] of Object.entries(record)) {
      const childSchema = properties[name];
      problems.push(
        ...(childSchema
          ? schemaProblems(schemas, childSchema, child, `${at}.${name}`)
          : [`${at}.${name}: undocumented`]),
      );
    }
  }
  return problems;
}
