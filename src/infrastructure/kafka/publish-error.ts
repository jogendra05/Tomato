/** Broker answers that refuse the record itself. Sending it again gives the same answer. */
const REFUSED_RECORD_TYPES = new Set([
  'MESSAGE_TOO_LARGE',
  'RECORD_LIST_TOO_LARGE',
  'INVALID_RECORD',
  'CORRUPT_MESSAGE',
  'INVALID_TIMESTAMP',
  'UNSUPPORTED_FOR_MESSAGE_FORMAT',
]);

/**
 * True when Kafka refused the record. Anything else (connection, timeout, no leader, missing
 * topic) is a fault of the broker or network, and says nothing about the event.
 */
export function isRecordRefused(error: unknown): boolean {
  let current: unknown = error;
  for (let depth = 0; depth < 5 && current instanceof Error; depth += 1) {
    // KafkaJS puts the broker's error name in `type`. Its error classes are not importable from ESM.
    if ('type' in current && REFUSED_RECORD_TYPES.has(String(current.type))) {
      return true;
    }
    current = current.cause;
  }
  return false;
}
