CREATE TABLE task_queues (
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
    PRIMARY KEY (queue_name, id),
    -- Go reads these as unsigned integers; a negative value would fail every
    -- scan of the row and abort whole reaper sweeps.
    CONSTRAINT task_queues_unsigned_check CHECK (id >= 0 AND seq >= 0 AND priority >= 0)
) PARTITION BY LIST (queue_name);

-- Catch-all for queues without their own partition (see database.AddQueuePartition).
CREATE TABLE task_queues_default PARTITION OF task_queues DEFAULT;

CREATE INDEX task_queues_ready_priority_idx
    ON task_queues (queue_name, priority DESC, seq ASC)
    WHERE lease_token IS NULL;

CREATE INDEX task_queues_ready_fifo_idx
    ON task_queues (queue_name, seq ASC)
    WHERE lease_token IS NULL;

CREATE INDEX task_queues_lease_token_idx
    ON task_queues (lease_token)
    WHERE lease_token IS NOT NULL;

CREATE INDEX task_queues_reap_idx
    ON task_queues (queue_name, lease_deadline)
    WHERE lease_token IS NOT NULL;

CREATE TABLE dead_letters (
    queue_name text NOT NULL,
    id bigint NOT NULL,
    seq bigint NOT NULL,
    priority bigint NOT NULL,
    type text NOT NULL,
    payload bytea NOT NULL,
    reason text NOT NULL,
    attempts int NOT NULL DEFAULT 0,
    dead_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (queue_name, id),
    CONSTRAINT dead_letters_unsigned_check CHECK (id >= 0 AND seq >= 0 AND priority >= 0)
) PARTITION BY LIST (queue_name);

CREATE TABLE dead_letters_default PARTITION OF dead_letters DEFAULT;

-- add_queue_partition gives queue its own partitions <table>_q_<queue> of
-- task_queues and dead_letters. search_path is pinned to the schema this
-- migration ran in, so callers never depend on their own search_path.
CREATE FUNCTION add_queue_partition(queue text) RETURNS void
LANGUAGE plpgsql
SET search_path FROM CURRENT
AS $$
DECLARE
    tbl text;
BEGIN
    IF queue IS NULL OR queue = '' THEN
        RAISE EXCEPTION 'queue name is required';
    END IF;
    FOREACH tbl IN ARRAY ARRAY['task_queues', 'dead_letters'] LOOP
        -- Longer names are silently truncated to 63 bytes (NAMEDATALEN-1),
        -- which could map two queues onto one partition.
        IF octet_length(tbl || '_q_' || queue) > 63 THEN
            RAISE EXCEPTION 'queue name % is too long: partition name exceeds 63 bytes', queue;
        END IF;
        EXECUTE format('CREATE TABLE %I.%I PARTITION OF %I.%I FOR VALUES IN (%L)',
            current_schema(), tbl || '_q_' || queue, current_schema(), tbl, queue);
    END LOOP;
END
$$;
