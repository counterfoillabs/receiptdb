-- 0.6: a DSR platform's request whose erasure a legal hold or a retention requirement deferred (roadmap M3-34, finding
-- AY-2). The platform was told "done" while the records stayed, and nothing linked the erasure that later completed to
-- the request. A row here says the request is still open: its subject (in plaintext while records about them are held,
-- as `holds.subject` is while a hold is active; the keyed hash once nothing is), which platform asked and what it needs
-- to be told the outcome (Transcend's job nonce), and when the deferral ended and the platform was told.
-- Locks: none on an existing table; the table starts empty.
CREATE TABLE IF NOT EXISTS dsr_requests (
    request_id   text PRIMARY KEY,
    subject      text NOT NULL,
    platform     text,             -- 'onetrust', 'transcend', or NULL: the platform-neutral route
    reply        jsonb NOT NULL DEFAULT '{}', -- what reporting the outcome needs (Transcend: {"nonce": ...})
    deferred_at  timestamptz NOT NULL DEFAULT now(),
    notified_at  timestamptz,      -- when the platform was told the erasure is deferred
    completed_at timestamptz,      -- when nothing of the request was held any more
    reported_at  timestamptz       -- when the platform was told it is complete
);
CREATE INDEX IF NOT EXISTS dsr_requests_open_idx ON dsr_requests (deferred_at) WHERE reported_at IS NULL;
