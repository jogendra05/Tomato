-- Two offers with the same batch_id were made together, to one rider. Single offers keep NULL.
ALTER TABLE "offers"
    ADD COLUMN "batch_id" UUID,
    ADD COLUMN "batch_position" SMALLINT,
    ADD COLUMN "confirmed_at" TIMESTAMPTZ(6);

-- Positions 1 and 2 only, each used once: a batch can never hold a third order.
ALTER TABLE "offers" ADD CONSTRAINT "offers_batch_shape" CHECK (
    ("batch_id" IS NULL AND "batch_position" IS NULL AND "confirmed_at" IS NULL)
    OR ("batch_id" IS NOT NULL AND "batch_position" IS NOT NULL AND "batch_position" IN (1, 2))
);
CREATE UNIQUE INDEX "offers_batch_position_idx" ON "offers"("batch_id", "batch_position") WHERE "batch_id" IS NOT NULL;
CREATE UNIQUE INDEX "offers_batch_order_idx" ON "offers"("batch_id", "order_id") WHERE "batch_id" IS NOT NULL;
