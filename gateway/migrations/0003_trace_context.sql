-- The trace a job belongs to, for the message that starts it. Empty when tracing is off.
ALTER TABLE outbox ADD COLUMN trace_context text NOT NULL DEFAULT '';
