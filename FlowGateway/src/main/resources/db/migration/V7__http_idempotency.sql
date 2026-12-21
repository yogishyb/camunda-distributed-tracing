-- HTTP request keys are independently scoped; a Kafka and HTTP profile may share a numeric ID.
CREATE TABLE http_ingestion_operation (
    operation_id char(64) PRIMARY KEY,
    profile_id bigint NOT NULL REFERENCES http_profile(id),
    action varchar(24) NOT NULL CHECK (action IN ('DIRECT','PUBLISH')),
    fingerprint char(64) NOT NULL,
    workflow varchar(200),
    workflow_version integer,
    status varchar(24) NOT NULL CHECK (status IN ('DISPATCHING','RETRY_PENDING','UNKNOWN','ACCEPTED','MANUAL_REVIEW')),
    lease_token uuid,
    lease_until timestamptz,
    review_deadline timestamptz NOT NULL,
    next_check_at timestamptz,
    result_key bigint,
    result_workflow varchar(200),
    result_version integer,
    result_message_id varchar(128),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    CHECK (status <> 'ACCEPTED' OR result_key IS NOT NULL)
);
CREATE INDEX http_ingestion_due ON http_ingestion_operation(next_check_at,lease_until)
    WHERE action='DIRECT' AND status IN ('UNKNOWN','DISPATCHING');
