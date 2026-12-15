ALTER TABLE otel_export ADD COLUMN counters jsonb NOT NULL DEFAULT '{}';
ALTER TABLE investigations ADD COLUMN mode text NOT NULL DEFAULT 'investigate';
ALTER TABLE investigations ADD COLUMN workload_prefix text;
CREATE TABLE finding_deliveries (
    finding_id uuid REFERENCES findings ON DELETE CASCADE,
    window_end bigint,
    body jsonb NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    retry_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (finding_id, window_end)
);
