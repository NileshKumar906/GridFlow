CREATE TABLE IF NOT EXISTS dlq_replay_tracking (
    dlq_topic text NOT NULL,
    dlq_partition integer NOT NULL,
    dlq_offset bigint NOT NULL,

    reason_code text,
    source_id text,
    flow_id text,

    replay_attempts integer NOT NULL DEFAULT 0,
    last_replayed_at timestamptz,
    last_replay_status text NOT NULL DEFAULT 'pending',
    last_replay_error text,

    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),

    PRIMARY KEY (dlq_topic, dlq_partition, dlq_offset),

    CONSTRAINT dlq_replay_status_check
        CHECK (last_replay_status IN ('pending', 'success', 'failed'))
);

CREATE INDEX IF NOT EXISTS dlq_replay_tracking_status_idx
    ON dlq_replay_tracking(last_replay_status);

CREATE INDEX IF NOT EXISTS dlq_replay_tracking_last_replayed_idx
    ON dlq_replay_tracking(last_replayed_at);
