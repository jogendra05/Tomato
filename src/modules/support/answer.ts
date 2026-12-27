import type { SupportReport } from './tools.js';

export function detectSupportIntent(question: string): 'where' | 'late' | 'unknown' {
  const normalized = question.trim().toLowerCase();
  // Whole words, because "latest" and "plate" contain "late".
  if (/\b(late|later|lateness|delay\w*|why)\b/.test(normalized)) {
    return 'late';
  }
  if (
    normalized.includes('where') ||
    normalized.includes('status') ||
    normalized.includes('location')
  ) {
    return 'where';
  }
  return 'unknown';
}

/** The placeholders a model may use. The server writes the sentence for each one. */
type FactPlaceholder = 'STATUS' | 'RIDER' | 'LOCATION' | 'ETA' | 'DELAY';

/** Every factual sentence an answer can contain. An empty one does not apply to this order. */
function factSentences({
  facts,
  delay,
  needsOperator,
}: SupportReport): Record<FactPlaceholder, string> {
  const status = `Your order is ${facts.status}.${
    needsOperator ? ' It needs help from our team, who have been alerted.' : ''
  }`;
  if (facts.status === 'DELIVERED' || facts.status === 'CANCELLED') {
    return { STATUS: status, RIDER: '', LOCATION: '', ETA: '', DELAY: '' };
  }

  const age = facts.last_seen_age_seconds;
  let location = 'The latest rider location is unavailable or stale.';
  if (facts.location_fresh) {
    location = `The latest rider location was received ${age ?? 0} seconds ago.`;
  } else if (age !== null) {
    location = `The latest rider location is stale: it was received ${age} seconds ago.`;
  }
  return {
    STATUS: status,
    RIDER: facts.assigned_rider_id ? 'A rider has been assigned.' : 'No rider is assigned yet.',
    LOCATION: location,
    ETA:
      facts.eta_minutes === null
        ? 'There is no current estimated delivery time.'
        : `The current estimated delivery time is ${facts.eta_minutes} minutes.`,
    DELAY: delay.summary,
  };
}

function join(sentences: string[]): string {
  return sentences.filter((sentence) => sentence.length > 0).join(' ');
}

export function buildDeterministicAnswer(question: string, report: SupportReport): string {
  const say = factSentences(report);
  return detectSupportIntent(question) === 'late'
    ? join([say.STATUS, say.DELAY, say.LOCATION, say.ETA])
    : join([say.STATUS, say.RIDER, say.LOCATION, say.ETA]);
}

/**
 * All that a model may write itself. Whole sentences, because even harmless single words can be
 * put together into a claim.
 */
export const COURTESY_SENTENCES = [
  'Hello.',
  'Thank you for asking.',
  'Thank you for your patience.',
  'We are sorry about the wait.',
  'We are sorry for the inconvenience.',
  'Please ask if you have another question.',
  'Thank you.',
];

/**
 * Builds the answer from a model's wording and the server's facts. Returns null when the model
 * wrote anything beyond those sentences, or left out the status, and then the fixed answer is used.
 */
export function renderModelAnswer(modelText: string, report: SupportReport): string | null {
  const say = factSentences(report);
  const isPlaceholder = (name: string): name is FactPlaceholder => Object.hasOwn(say, name);

  let hasStatus = false;
  const parts = modelText.split(/\{([^{}]*)\}/);
  const rendered: string[] = [];
  for (const [index, part] of parts.entries()) {
    // split() returns the text between placeholders at even positions, their names at odd ones.
    if (index % 2 === 1) {
      if (!isPlaceholder(part)) {
        return null;
      }
      hasStatus ||= part === 'STATUS';
      rendered.push(say[part]);
      continue;
    }
    // Punctuation right after a placeholder follows a sentence that already has its own.
    const sentences = part.replace(/^[\s.,!]+/, '').match(/[^.!]+[.!]?/g) ?? [];
    for (const sentence of sentences) {
      const words = sentence.replace(/[.!]$/, '').trim().toLowerCase();
      if (words.length === 0) {
        continue;
      }
      const allowed = COURTESY_SENTENCES.find((text) => text.toLowerCase() === `${words}.`);
      if (!allowed) {
        return null;
      }
      rendered.push(allowed);
    }
  }
  return hasStatus ? join(rendered) : null;
}
