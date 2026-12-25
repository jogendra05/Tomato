/** Error name, code and port only. Messages can contain connection strings. */
export function describeStartError(error: unknown): string {
  if (!(error instanceof Error)) {
    return 'unknown error';
  }
  const { code, port } = error as { code?: unknown; port?: unknown };
  return [
    error.name,
    ...(typeof code === 'string' ? [code] : []),
    ...(typeof port === 'number' ? [`port ${port}`] : []),
  ].join(' ');
}
