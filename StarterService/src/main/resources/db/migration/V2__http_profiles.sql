CREATE TABLE http_profile (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name varchar(100) NOT NULL UNIQUE,
    mode varchar(20) NOT NULL CHECK (mode IN ('DIRECT','MESSAGE_START','CALLBACK')),
    message_id bigint NOT NULL REFERENCES message_definition(id),
    workflow varchar(200),
    workflow_version integer CHECK (workflow_version > 0),
    active boolean NOT NULL DEFAULT false,
    CHECK ((mode = 'DIRECT' AND workflow IS NOT NULL AND btrim(workflow) <> '')
        OR (mode <> 'DIRECT' AND workflow IS NULL AND workflow_version IS NULL))
);
