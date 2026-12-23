export const DOMAIN_EVENTS_TOPIC = 'tomato.domain-events.v1';
export const DOMAIN_EVENTS_DLQ_TOPIC = 'tomato.domain-events.v1.dlq';

export const DOMAIN_EVENT_TOPICS = [DOMAIN_EVENTS_TOPIC, DOMAIN_EVENTS_DLQ_TOPIC] as const;
