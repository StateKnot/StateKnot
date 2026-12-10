-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE stateknot.artifact_publication_delete_dispatches (
    tenant_id text NOT NULL,
    operation_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(operation_id)),
    artifact_id uuid NOT NULL,
    generation uuid NOT NULL,
    run_id uuid NOT NULL,
    archive_operation_id uuid NOT NULL,
    policy_revision bigint NOT NULL,
    storage_namespace text NOT NULL,
    bucket text NOT NULL,
    region text NOT NULL,
    bucket_owner text NOT NULL,
    object_key text NOT NULL,
    version_id text COLLATE "C" NOT NULL CHECK (
        octet_length(version_id) BETWEEN 1 AND 1024 AND version_id ~ '^[!-~]+$'
        AND lower(version_id) <> 'null'
    ),
    verified_length bigint NOT NULL CHECK (verified_length >= 0),
    verified_digest bytea NOT NULL CHECK (octet_length(verified_digest) = 32),
    retention_required_until timestamptz(6) NOT NULL CHECK (isfinite(retention_required_until)),
    dispatched_at timestamptz(6) NOT NULL CHECK (
        isfinite(dispatched_at) AND dispatched_at < retention_required_until
    ),
    dispatched_by text NOT NULL,
    absence_observed_at timestamptz(6),
    absence_recorded_at timestamptz(6),
    absence_recorded_by text,
    PRIMARY KEY (tenant_id, operation_id),
    FOREIGN KEY (tenant_id, artifact_id, generation)
        REFERENCES stateknot.artifact_publications (tenant_id, artifact_id, generation) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id)
        REFERENCES stateknot.run_retirements (tenant_id, run_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, archive_operation_id)
        REFERENCES stateknot.run_archive_artifact_receipts (tenant_id, operation_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, policy_revision)
        REFERENCES stateknot.run_retention_policies (tenant_id, revision) ON DELETE RESTRICT,
    CHECK (
        num_nonnulls(absence_observed_at, absence_recorded_at, absence_recorded_by) = 0
        OR (num_nonnulls(absence_observed_at, absence_recorded_at, absence_recorded_by) = 3
            AND isfinite(absence_observed_at) AND isfinite(absence_recorded_at)
            AND dispatched_at <= absence_observed_at AND absence_observed_at <= absence_recorded_at
            AND dispatched_by <> absence_recorded_by)
    )
);
REVOKE ALL ON TABLE stateknot.artifact_publication_delete_dispatches FROM PUBLIC;

CREATE INDEX artifact_publication_delete_dispatches_pending_operation
    ON stateknot.artifact_publication_delete_dispatches (tenant_id, operation_id)
    WHERE absence_recorded_at IS NULL;

CREATE TRIGGER artifact_publication_delete_dispatches_immutable
    BEFORE DELETE OR TRUNCATE ON stateknot.artifact_publication_delete_dispatches
    FOR EACH STATEMENT EXECUTE FUNCTION stateknot.reject_run_retention_edit();

CREATE FUNCTION stateknot.guard_artifact_publication_delete_settlement()
RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog
AS $$
DECLARE
    settlement_fields constant text[] := ARRAY['absence_observed_at','absence_recorded_at','absence_recorded_by'];
BEGIN
    IF OLD.absence_recorded_at IS NOT NULL OR NEW.absence_recorded_at IS NULL
        OR (to_jsonb(NEW) - settlement_fields) IS DISTINCT FROM (to_jsonb(OLD) - settlement_fields) THEN
        RAISE EXCEPTION 'Artifact deletion dispatch evidence is immutable' USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.guard_artifact_publication_delete_settlement() FROM PUBLIC;

CREATE TRIGGER artifact_publication_delete_dispatches_settlement
    BEFORE UPDATE ON stateknot.artifact_publication_delete_dispatches
    FOR EACH ROW EXECUTE FUNCTION stateknot.guard_artifact_publication_delete_settlement();

CREATE OR REPLACE FUNCTION stateknot.require_new_run_retention_operation(p_tenant text, p_operation uuid)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM stateknot.run_retention_policies
               WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_legal_holds
                   WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_retirements
                   WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_archive_receipts
                   WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.artifact_publication_delete_dispatches
                   WHERE tenant_id = p_tenant AND operation_id = p_operation) THEN
        RAISE EXCEPTION 'Run retention operation conflicts with a durable receipt' USING ERRCODE = '23505';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.require_new_run_retention_operation(text, uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.authorize_artifact_publication_delete(
    p_tenant text, p_artifact uuid, p_generation uuid, p_operation uuid, p_archive_operation uuid,
    p_policy_revision bigint, p_namespace text, p_bucket text, p_region text, p_bucket_owner text,
    p_version text, p_verified_length bigint, p_verified_digest bytea
) RETURNS stateknot.artifact_publication_delete_dispatches
LANGUAGE plpgsql VOLATILE SECURITY INVOKER SET search_path = pg_catalog
AS $$
BEGIN
    -- A verified replacement or archive preserves bytes, not the original
    -- provider version. Neither a tenant lock nor a timeout fences a DELETE
    -- already accepted by the provider. Gate both new dispatch and retries.
    RAISE EXCEPTION 'Artifact cleanup requires verified storage-side protection against in-flight deletion'
        USING ERRCODE = '0A000';
END;
$$;
REVOKE ALL ON FUNCTION stateknot.authorize_artifact_publication_delete(
    text,uuid,uuid,uuid,uuid,bigint,text,text,text,text,text,bigint,bytea
) FROM PUBLIC;

CREATE FUNCTION stateknot.get_artifact_publication_delete(p_tenant text, p_operation uuid)
RETURNS SETOF stateknot.artifact_publication_delete_dispatches
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $$
    SELECT d.* FROM stateknot.artifact_publication_delete_dispatches d
    WHERE d.tenant_id = p_tenant AND d.operation_id = p_operation
$$;
REVOKE ALL ON FUNCTION stateknot.get_artifact_publication_delete(text,uuid) FROM PUBLIC;

-- Each historical request has its own operation, even for the same version.
-- A settled operation can still be used as a keyset cursor.
CREATE FUNCTION stateknot.list_pending_artifact_publication_deletes(
    p_tenant text, p_after_operation uuid, p_limit integer
) RETURNS SETOF stateknot.artifact_publication_delete_dispatches
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $$
BEGIN
    IF p_tenant IS NULL OR octet_length(p_tenant) NOT BETWEEN 1 AND 128
        OR p_tenant COLLATE "C" !~ '^[A-Za-z0-9._:-]+$' OR p_tenant IN ('.','..')
        OR (p_after_operation IS NOT NULL AND NOT stateknot.is_uuid_v7(p_after_operation))
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 64 THEN
        RAISE EXCEPTION 'invalid pending Artifact deletion page' USING ERRCODE = '22023';
    END IF;
    RETURN QUERY SELECT d.* FROM stateknot.artifact_publication_delete_dispatches d
        WHERE d.tenant_id = p_tenant AND d.absence_recorded_at IS NULL
            AND d.operation_id > coalesce(p_after_operation,'00000000-0000-0000-0000-000000000000'::uuid)
        ORDER BY d.operation_id LIMIT p_limit;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.list_pending_artifact_publication_deletes(text,uuid,integer) FROM PUBLIC;

CREATE FUNCTION stateknot.record_artifact_publication_absence(
    p_tenant text, p_operation uuid, p_namespace text, p_bucket text, p_region text, p_bucket_owner text,
    p_key text, p_version text, p_observed_at timestamptz
) RETURNS stateknot.artifact_publication_delete_dispatches
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    dispatch stateknot.artifact_publication_delete_dispatches;
    recorded_at timestamptz(6);
BEGIN
    PERFORM stateknot.lock_run_retention_tenant(p_tenant, p_operation);
    SELECT * INTO dispatch FROM stateknot.artifact_publication_delete_dispatches d
    WHERE d.tenant_id = p_tenant AND d.operation_id = p_operation;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Artifact deletion dispatch not found' USING ERRCODE = 'P0002';
    END IF;
    IF ROW(dispatch.storage_namespace COLLATE "C", dispatch.bucket COLLATE "C", dispatch.region COLLATE "C",
           dispatch.bucket_owner COLLATE "C", dispatch.object_key COLLATE "C", dispatch.version_id)
        IS DISTINCT FROM ROW(p_namespace, p_bucket, p_region, p_bucket_owner, p_key, p_version) THEN
        RAISE EXCEPTION 'Artifact absence observation conflicts with the durable dispatch' USING ERRCODE = '23505';
    END IF;
    IF dispatch.dispatched_by = session_user THEN
        RAISE EXCEPTION 'Artifact absence requires an independent observer' USING ERRCODE = '42501';
    END IF;
    recorded_at := clock_timestamp();
    IF p_observed_at IS NULL OR NOT isfinite(p_observed_at)
        OR p_observed_at < dispatch.dispatched_at OR p_observed_at > recorded_at THEN
        RAISE EXCEPTION 'invalid Artifact absence observation time' USING ERRCODE = '22023';
    END IF;
    IF dispatch.absence_recorded_at IS NOT NULL THEN
        RETURN dispatch;
    END IF;
    UPDATE stateknot.artifact_publication_delete_dispatches d
        SET absence_observed_at = p_observed_at, absence_recorded_at = recorded_at, absence_recorded_by = session_user
        WHERE d.tenant_id = p_tenant AND d.operation_id = p_operation RETURNING d.* INTO dispatch;
    RETURN dispatch;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.record_artifact_publication_absence(
    text,uuid,text,text,text,text,text,text,timestamptz
) FROM PUBLIC;
