CREATE TABLE connection_profile_instance (
    entry_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    profile_type varchar(10) NOT NULL CHECK (profile_type IN ('HTTP','KAFKA')),
    profile_id bigint NOT NULL,
    process_instance_key bigint NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX profile_instance_history ON connection_profile_instance(profile_type, profile_id, entry_id DESC);
