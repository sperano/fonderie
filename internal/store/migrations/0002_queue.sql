-- The scheduler's columns and invariants. first_seen_at is when a
-- branch-head row's first request arrived (its quiet window never ends
-- after first_seen_at + maxWaitSeconds); merged_ids are the ids of the
-- branch-head requests of the same key and branch merged into this row.
ALTER TABLE builds ADD COLUMN first_seen_at timestamptz;
ALTER TABLE builds ADD COLUMN merged_ids text[] NOT NULL DEFAULT '{}';

-- At most one running build per key, whatever writes the row.
CREATE UNIQUE INDEX builds_one_running ON builds (image, environment)
    WHERE state = 'running';

-- At most one pending branch-head row per key and branch: newer heads
-- update it instead of adding a row.
CREATE UNIQUE INDEX builds_one_pending_head ON builds (image, environment, branch)
    WHERE kind = 'branch-head' AND state IN ('queued', 'waiting');

-- Get by a merged request id.
CREATE INDEX builds_merged_ids ON builds USING gin (merged_ids);
