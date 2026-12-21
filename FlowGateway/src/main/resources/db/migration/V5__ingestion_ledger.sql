-- The ledger owns new ingestion decisions; V4 dead letters are retained for historical compatibility.
CREATE TABLE kafka_ingestion_policy (
    profile_id bigint PRIMARY KEY REFERENCES inbound_profile(id),
    deduplication varchar(24) NOT NULL CHECK (deduplication IN ('RECORD','TOPIC')),
    id_source varchar(24) CHECK (id_source IN ('KAFKA_KEY','HEADER','JSON_POINTER')),
    id_selector varchar(512),
    initial_delay_ms bigint NOT NULL CHECK (initial_delay_ms > 0),
    max_delay_ms bigint NOT NULL CHECK (max_delay_ms >= initial_delay_ms),
    review_after_ms bigint NOT NULL CHECK (review_after_ms >= initial_delay_ms),
    CHECK ((deduplication='RECORD' AND id_source IS NULL AND id_selector IS NULL)
        OR (deduplication='TOPIC' AND id_source IS NOT NULL))
);

CREATE TABLE ingestion_record (
    ingestion_id char(64) PRIMARY KEY,
    profile_id bigint NOT NULL REFERENCES inbound_profile(id),
    profile_name varchar(100) NOT NULL,
    cluster_name varchar(100) NOT NULL,
    consumer_group varchar(200) NOT NULL,
    topic varchar(249) NOT NULL,
    payload_hash char(64) NOT NULL,
    workflow varchar(200) NOT NULL,
    workflow_version integer,
    message_name varchar(100) NOT NULL,
    message_version integer NOT NULL,
    status varchar(48) NOT NULL CHECK (status IN ('RECEIVED','DISPATCHING','RETRY_PENDING',
        'UNKNOWN_RETRY_SCHEDULED','ACCEPTED','SYSTEM_REJECTED','MANUAL_REVIEW_REQUIRED',
        'OPERATOR_CONFIRMED','OPERATOR_REJECTED')),
    dispatch_attempts integer NOT NULL DEFAULT 0,
    reconciliation_attempts integer NOT NULL DEFAULT 0,
    initial_delay_ms bigint NOT NULL,
    max_delay_ms bigint NOT NULL,
    review_after_ms bigint NOT NULL,
    next_check_at timestamptz,
    review_deadline timestamptz,
    manual_review_at timestamptz,
    lease_token uuid,
    lease_expires_at timestamptz,
    process_instance_key bigint,
    failure_code varchar(64),
    failure_reason text,
    technical_detail varchar(128),
    -- Payload bytes are retained only for failed/handed-off events, not normal successes.
    failed_payload bytea,
    failed_key bytea,
    failed_headers jsonb,
    failed_record_timestamp bigint,
    operator_reason varchar(500),
    resolved_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    CHECK (status NOT IN ('ACCEPTED','OPERATOR_CONFIRMED') OR process_instance_key IS NOT NULL)
);
CREATE UNIQUE INDEX ingestion_confirmed_instance ON ingestion_record(process_instance_key) WHERE process_instance_key IS NOT NULL;
CREATE INDEX ingestion_profile_history ON ingestion_record(profile_id, created_at DESC, ingestion_id);
CREATE INDEX ingestion_reconciliation_due ON ingestion_record(next_check_at, lease_expires_at)
    WHERE status='UNKNOWN_RETRY_SCHEDULED';

-- Physical receipt identity remains independent of the business-event identity.
CREATE TABLE ingestion_receipt (
    record_id char(64) PRIMARY KEY,
    ingestion_id char(64) NOT NULL REFERENCES ingestion_record(ingestion_id),
    profile_id bigint NOT NULL REFERENCES inbound_profile(id),
    cluster_name varchar(100) NOT NULL,
    consumer_group varchar(200) NOT NULL,
    topic varchar(249) NOT NULL,
    partition_number integer NOT NULL,
    record_offset bigint NOT NULL,
    record_timestamp bigint NOT NULL,
    payload_hash char(64) NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(profile_id, cluster_name, consumer_group, topic, partition_number, record_offset)
);
CREATE INDEX ingestion_receipt_event ON ingestion_receipt(ingestion_id);

CREATE VIEW ingestion_dead_letter AS
SELECT * FROM ingestion_record WHERE failure_code IS NOT NULL;
