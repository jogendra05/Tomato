-- Dispatch gave up after its last retry. The order stays READY and can be queued again.
ALTER TYPE "DispatchStatus" ADD VALUE 'EXHAUSTED';

-- Why an order needs an operator.
CREATE TYPE "OpsAttentionReason" AS ENUM ('RESTAURANT_TIMEOUT', 'DISPATCH_EXHAUSTED');

ALTER TABLE "orders"
    ADD COLUMN "accept_deadline_at" TIMESTAMPTZ(6),
    ADD COLUMN "ops_attention_reason" "OpsAttentionReason",
    ADD COLUMN "ops_attention_at" TIMESTAMPTZ(6);

-- Rider-to-restaurant travel time when the offer was made. Null for older offers.
ALTER TABLE "offers" ADD COLUMN "pickup_travel_minutes" DOUBLE PRECISION;

-- Partial indexes, so ordinary orders cost nothing.
CREATE INDEX "orders_ops_attention_idx" ON "orders"("ops_attention_at") WHERE "ops_attention_at" IS NOT NULL;
CREATE INDEX "outbox_events_dead_lettered_idx" ON "outbox_events"("dead_lettered_at") WHERE "dead_lettered_at" IS NOT NULL AND "published_at" IS NULL;

-- For the retention cleanup.
CREATE INDEX "outbox_events_published_at_idx" ON "outbox_events"("published_at") WHERE "published_at" IS NOT NULL;
CREATE INDEX "consumer_inbox_processed_at_idx" ON "consumer_inbox"("processed_at");

-- For the operations list and its cleanup.
CREATE INDEX "delay_assessments_assessed_at_id_idx" ON "delay_assessments"("assessed_at", "id");
