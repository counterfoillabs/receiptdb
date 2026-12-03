-- 0.6: per-tenant webhooks with dead letters (ADR-0028, decision 31, roadmap M3-02). An event a webhook endpoint's
-- receiver refused as content: pending (`dead_at` null) while it is retried, with its attempts and whether the receiver
-- accepted another event while refusing it (`evidence`: only such an event leaves the line, and only such an event
-- is ever dead-lettered); a dead letter once `dead_at` is set. Keyed by the endpoint's cursor key, so M3-22's sinks
-- keep their own. The row copies nothing from the event: the feed holds it, and archiving the event takes the row
-- with it (the cascade). The endpoint's cursor and state are rows of `settings`, as the cursor was.
-- Locks: one new table; its foreign key takes a SHARE ROW EXCLUSIVE lock on `events` for an instant (writes to the
-- event log wait for it, reads don't).
CREATE TABLE IF NOT EXISTS webhook_dead_letters (
    cursor_key          text NOT NULL,
    event_id            bigint NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    attempts            integer NOT NULL DEFAULT 1,
    evidence            boolean NOT NULL DEFAULT false,
    first_refused_at    timestamptz NOT NULL DEFAULT now(),
    next_attempt_at     timestamptz,
    last_status         integer,
    last_error          text,
    replay_requested_at timestamptz,
    dead_at             timestamptz,
    PRIMARY KEY (cursor_key, event_id)
);
CREATE INDEX IF NOT EXISTS webhook_dead_letters_event_idx ON webhook_dead_letters (event_id);
