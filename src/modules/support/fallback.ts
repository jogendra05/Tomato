import type { DelayClassification } from './delay.js';
import type { SupportFacts } from './tools.js';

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

export function buildDeterministicAnswer(options: {
  question: string;
  facts: SupportFacts;
  delay: DelayClassification;
}): string {
  const intent = detectSupportIntent(options.question);
  const locationText = options.facts.location_fresh
    ? `The latest rider location was received ${options.facts.last_seen_age_seconds ?? 0} seconds ago.`
    : 'The latest rider location is unavailable or stale.';
  const etaText =
    options.facts.eta_minutes === null
      ? 'There is no current estimated delivery time.'
      : `The current estimated delivery time is ${options.facts.eta_minutes} minutes.`;
  const assignmentText = options.facts.assigned_rider_id
    ? 'A rider has been assigned.'
    : 'No rider is assigned yet.';

  if (intent === 'late') {
    return `The order is ${options.facts.status}. ${options.delay.summary} ${locationText} ${etaText}`;
  }

  return `Your order is ${options.facts.status}. ${assignmentText} ${locationText} ${etaText}`;
}

function extractDecimals(answer: string): number[] {
  return [...answer.matchAll(/-?\d+\.\d+/g)].map((match) => Number(match[0]));
}

function mentionsLiveLocation(answer: string): boolean {
  return /\b(live|current location|located at|lat(?:itude)?|lng|lon(?:gitude)?)\b/i.test(answer);
}

function coordinatesMatch(answer: string, lat: number, lng: number): boolean {
  const numbers = extractDecimals(answer);
  const hasLat = numbers.some((value) => Math.abs(value - lat) < 0.0001);
  const hasLng = numbers.some((value) => Math.abs(value - lng) < 0.0001);
  return hasLat && hasLng;
}

function mentionsUnmatchedCoordinates(answer: string, lat: number, lng: number): boolean {
  const decimals = extractDecimals(answer);
  if (decimals.length === 0) {
    return false;
  }
  return decimals.some(
    (value) => Math.abs(value - lat) >= 0.0001 && Math.abs(value - lng) >= 0.0001,
  );
}

export function answerInventsFacts(answer: string, facts: SupportFacts): boolean {
  const statuses = ['PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED'];
  const mentioned = statuses.filter((status) => answer.toUpperCase().includes(status));
  if (mentioned.some((status) => status !== facts.status)) {
    return true;
  }

  if (!facts.location_fresh || !facts.rider_location) {
    if (mentionsLiveLocation(answer) || extractDecimals(answer).length > 0) {
      return true;
    }
  } else if (
    mentionsUnmatchedCoordinates(answer, facts.rider_location.lat, facts.rider_location.lng) ||
    (mentionsLiveLocation(answer) &&
      extractDecimals(answer).length > 0 &&
      !coordinatesMatch(answer, facts.rider_location.lat, facts.rider_location.lng))
  ) {
    return true;
  }

  const etaMatch = answer.match(/(\d+)\s+minutes?/i);
  if (etaMatch) {
    const claimedEta = Number(etaMatch[1]);
    if (facts.eta_minutes === null || claimedEta !== facts.eta_minutes) {
      return true;
    }
  }

  return false;
}
