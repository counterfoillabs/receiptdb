-- 0.6: retention requirements that defer erasure (ADR-0026, decision 29, roadmap M3-15). A requirement keeps records
-- of a kind for at least `keep_days` from their creation, naming the obligation it meets (FINRA 4511, SEC 17a-4,
-- GDPR Art. 17(3)(b)'s legal obligation). An erasure that reaches a retained record treats it as a legal hold does
-- (ADR-0018): status `held`, a `held_erasures` row, listed in the certificate; it completes once nothing keeps the
-- record (`complete_deferred_erasures`, run by `receipt retention`). Never edited: a change is a retirement and a new
-- requirement, so what applied when stays readable.
-- Locks: none on existing tables (one new table).
CREATE TABLE IF NOT EXISTS retention_requirements (
    id            text PRIMARY KEY,
    kind          text NOT NULL,
    keep_days     integer NOT NULL CHECK (keep_days > 0),
    authority     text NOT NULL,
    reason        text NOT NULL,
    created_by    text,
    created_at    timestamptz NOT NULL DEFAULT now(),
    retired_at    timestamptz,
    retired_by    text,
    retire_reason text
);
CREATE INDEX IF NOT EXISTS retention_requirements_live_idx ON retention_requirements (kind) WHERE retired_at IS NULL;
