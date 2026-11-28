-- One row per build request: the queue and its history. The scheduler,
-- not yet in this repository, owns the transitions; the checks below keep
-- the vocabulary closed whatever writes the row.
CREATE TABLE builds (
    id           text        PRIMARY KEY CHECK (id ~ '^[a-z0-9-]{1,30}$'),
    image        text        NOT NULL,
    environment  text        NOT NULL,
    kind         text        NOT NULL CHECK (kind IN ('manual', 'branch-head')),
    ref          text        NOT NULL,
    branch       text,
    sha          text,
    state        text        NOT NULL CHECK (state IN ('queued', 'waiting', 'running',
                     'succeeded', 'failed', 'superseded', 'deferred', 'cancelled')),
    requested_by text        NOT NULL,
    source       text        NOT NULL CHECK (source IN ('api', 'push', 'reconcile')),
    not_before   timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    started_at   timestamptz,
    finished_at  timestamptz,
    task_name    text,
    attempt      integer     NOT NULL DEFAULT 1 CHECK (attempt >= 1),
    result       jsonb,
    reason       text
);

CREATE INDEX builds_key_state ON builds (image, environment, state);
CREATE INDEX builds_created_at ON builds (created_at);
