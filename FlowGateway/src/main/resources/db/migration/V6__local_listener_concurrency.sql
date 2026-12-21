-- Concurrency belongs to the local listener, not Kubernetes replicas.
ALTER TABLE inbound_profile ADD COLUMN concurrency integer NOT NULL DEFAULT 1
    CHECK (concurrency BETWEEN 1 AND 64);
