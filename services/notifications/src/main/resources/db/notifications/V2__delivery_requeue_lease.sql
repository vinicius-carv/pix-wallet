-- A queue message can be lost (restart of an in-memory emulator, purge, redrive): an enqueued row older than the lease is queued again
ALTER TABLE webhook_deliveries ADD COLUMN enqueued_at TIMESTAMPTZ NULL;
DROP INDEX webhook_deliveries_due_idx;
CREATE INDEX webhook_deliveries_due_idx ON webhook_deliveries (next_attempt_at) WHERE status = 'PENDING';
