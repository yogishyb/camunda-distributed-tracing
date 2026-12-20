CREATE TABLE message_definition (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name varchar(100) NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    description varchar(500) NOT NULL DEFAULT '',
    sample jsonb NOT NULL,
    UNIQUE (name, version)
);

CREATE TABLE inbound_profile (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name varchar(100) NOT NULL UNIQUE,
    cluster_name varchar(100) NOT NULL,
    topic varchar(249) NOT NULL,
    group_id varchar(200) NOT NULL,
    message_id bigint NOT NULL REFERENCES message_definition(id),
    workflow varchar(200) NOT NULL,
    workflow_version integer CHECK (workflow_version > 0),
    active boolean NOT NULL DEFAULT false,
    UNIQUE (cluster_name, topic, group_id)
);
