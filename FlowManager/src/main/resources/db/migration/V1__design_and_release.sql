-- Design storage is separate from Gateway's runtime database.
CREATE TABLE design_artifact (
    id uuid PRIMARY KEY,
    kind varchar(32) NOT NULL CHECK (kind IN ('WORKFLOW','MESSAGE','CONNECTION','MAPPING')),
    name varchar(100) NOT NULL,
    latest_revision integer NOT NULL CHECK (latest_revision > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kind, name)
);
CREATE TABLE design_revision (
    artifact_id uuid NOT NULL REFERENCES design_artifact(id),
    revision integer NOT NULL CHECK (revision > 0),
    content jsonb NOT NULL CHECK (jsonb_typeof(content) = 'object'),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (artifact_id, revision)
);
CREATE TABLE release_request (
    id uuid PRIMARY KEY,
    name varchar(100) NOT NULL,
    environment varchar(100) NOT NULL,
    status varchar(24) NOT NULL CHECK (status IN ('PENDING_REVIEW','APPROVED','REJECTED')),
    created_at timestamptz NOT NULL DEFAULT now(),
    reviewed_at timestamptz,
    review_reason varchar(500),
    CHECK ((status = 'PENDING_REVIEW' AND reviewed_at IS NULL AND review_reason IS NULL)
        OR (status <> 'PENDING_REVIEW' AND reviewed_at IS NOT NULL AND review_reason IS NOT NULL))
);
CREATE TABLE release_item (
    release_id uuid NOT NULL REFERENCES release_request(id),
    artifact_id uuid NOT NULL,
    revision integer NOT NULL,
    PRIMARY KEY (release_id, artifact_id),
    FOREIGN KEY (artifact_id, revision) REFERENCES design_revision(artifact_id, revision)
);
CREATE INDEX release_request_created ON release_request(created_at DESC, id);
