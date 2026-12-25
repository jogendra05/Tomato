-- The count now means retries already used, so orders on their way to a rider start with a full set.
-- That includes orders with a rider, because they are dispatched again if the rider goes offline.
UPDATE "orders" SET "dispatch_attempt_count" = 0
WHERE "status" = 'READY' AND "dispatch_attempt_count" > 0;
