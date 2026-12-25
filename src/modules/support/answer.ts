import type { SupportReport } from './tools.js';

export function detectSupportIntent(question: string): 'where' | 'late' | 'unknown' {
  const normalized = question.trim().toLowerCase();
  if (normalized.includes('late') || normalized.includes('delay') || normalized.includes('why')) {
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
 * Words a model may write itself. It is a list of what is allowed, because no list of forbidden
 * phrases can cover every way to invent a fact. Nothing here can state a status, place, time,
 * name, number or promise.
 */
const COURTESY_WORDS = new Set(
  `a about am and any apologies apologize appreciate are asking at below can check checked details
  dear for frustrating happy hello help here hi how i inconvenience info information is know let
  looked me message moment much of our out patience please question reaching sorry thank thanks that
  the this to understand up update us very waiting we what you your`.split(/\s+/),
);

/**
 * Builds the answer from a model's wording and the server's facts. Returns null when the model
 * wrote anything beyond courtesy, or left out the status, and then the fixed answer is used.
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
    if (!/^[A-Za-z\s.,!'’-]*$/.test(part)) {
      return null;
    }
    const words = part.toLowerCase().match(/[a-z]+/g) ?? [];
    if (words.some((word) => !COURTESY_WORDS.has(word))) {
      return null;
    }
    // Punctuation that belonged to a placeholder would follow a finished sentence.
    rendered.push(index === 0 ? part.trim() : part.replace(/^[\s.,!]+/, '').trim());
  }
  return hasStatus ? join(rendered) : null;
}
