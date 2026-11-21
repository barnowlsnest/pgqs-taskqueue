CREATE TABLE taskqueue_tasks (
    queue_name text NOT NULL,
    id bigint NOT NULL,
    seq bigint NOT NULL,
    priority bigint NOT NULL,
    type text NOT NULL,
    payload bytea NOT NULL,
    attempt int NOT NULL DEFAULT 0,
    lease_token text NULL,
    lease_deadline timestamptz NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (queue_name, id)
);

CREATE INDEX taskqueue_tasks_ready_priority_idx
    ON taskqueue_tasks (queue_name, priority DESC, seq ASC)
    WHERE lease_token IS NULL;

CREATE INDEX taskqueue_tasks_ready_fifo_idx
    ON taskqueue_tasks (queue_name, seq ASC)
    WHERE lease_token IS NULL;

CREATE INDEX taskqueue_tasks_lease_token_idx
    ON taskqueue_tasks (lease_token)
    WHERE lease_token IS NOT NULL;

CREATE INDEX taskqueue_tasks_reap_idx
    ON taskqueue_tasks (queue_name, lease_deadline)
    WHERE lease_token IS NOT NULL;

CREATE TABLE taskqueue_dead_letters (
    queue_name text NOT NULL,
    id bigint NOT NULL,
    seq bigint NOT NULL,
    priority bigint NOT NULL,
    type text NOT NULL,
    payload bytea NOT NULL,
    reason text NOT NULL,
    attempts int NOT NULL DEFAULT 0,
    dead_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (queue_name, id)
);
