-- Explicit installation in an empty, dedicated database by its owner only.
CREATE TABLE publications (
    month date NOT NULL CHECK (extract(day FROM month) = 1),
    version bigint NOT NULL CHECK (version > 0),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    status text NOT NULL CHECK (status IN ('intent', 'complete')),
    manifest jsonb NOT NULL,
    query_id text NOT NULL UNIQUE,
    PRIMARY KEY (month, version)
);
CREATE TABLE operations (
    operation_id uuid PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('raw', 'staging', 'silver')),
    month date NOT NULL CHECK (extract(day FROM month) = 1),
    raw_digest text NOT NULL CHECK (raw_digest ~ '^[0-9a-f]{64}$'),
    status text NOT NULL CHECK (status IN ('reserved', 'complete')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Global, independent of kind/month and independent of session lock lifetime.
CREATE UNIQUE INDEX one_unresolved_operation ON operations ((true)) WHERE status = 'reserved';
CREATE FUNCTION guard_coordinator_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Coordinator history cannot be deleted';
    END IF;
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> (CASE TG_TABLE_NAME WHEN 'publications' THEN 'intent' ELSE 'reserved' END) THEN
            RAISE EXCEPTION 'Invalid initial state';
        END IF;
    ELSE
        IF (to_jsonb(NEW) - 'status') IS DISTINCT FROM (to_jsonb(OLD) - 'status')
           OR NOT (NEW.status = OLD.status OR (NEW.status = 'complete' AND OLD.status IN ('intent', 'reserved'))) THEN
            RAISE EXCEPTION 'Invalid coordinator transition';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER publications_transition BEFORE INSERT OR UPDATE OR DELETE ON publications
FOR EACH ROW EXECUTE FUNCTION guard_coordinator_transition();
CREATE TRIGGER operations_transition BEFORE INSERT OR UPDATE OR DELETE ON operations
FOR EACH ROW EXECUTE FUNCTION guard_coordinator_transition();
