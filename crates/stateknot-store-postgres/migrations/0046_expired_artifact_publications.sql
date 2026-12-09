-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

CREATE INDEX artifact_publications_registration_history ON stateknot.artifact_publications
    (tenant_id, registration_key_digest, generation DESC);
CREATE INDEX artifact_publications_expiring ON stateknot.artifact_publications
    (tenant_id, storage_namespace, expires_at, artifact_id, generation)
    WHERE retired_at IS NULL AND committed_at IS NULL;
CREATE INDEX artifact_publications_retired_scan ON stateknot.artifact_publications
    (tenant_id, storage_namespace, retired_at, artifact_id, generation)
    WHERE retired_at IS NOT NULL;

CREATE OR REPLACE FUNCTION stateknot.reserve_artifact_publication(
    p_tenant text, p_artifact uuid, p_run uuid, p_event uuid,
    p_registration bytea, p_reference bytea, p_namespace text, p_generation uuid
) RETURNS TABLE (object_key text, is_registered boolean)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    existing stateknot.artifacts;
    pending stateknot.artifact_publications;
    previous_registration_artifact uuid;
    observed_at timestamptz(6);
BEGIN
    IF p_artifact IS NULL OR NOT stateknot.is_uuid_v7(p_artifact)
        OR p_run IS NULL OR NOT stateknot.is_uuid_v7(p_run)
        OR p_event IS NULL OR NOT stateknot.is_uuid_v7(p_event)
        OR p_generation IS NULL OR NOT stateknot.is_uuid_v7(p_generation)
        OR octet_length(p_registration) IS DISTINCT FROM 32
        OR octet_length(p_reference) IS DISTINCT FROM 32
        OR p_namespace IS NULL OR octet_length(p_namespace) NOT BETWEEN 1 AND 128
        OR p_namespace COLLATE "C" !~ '^[A-Za-z0-9][A-Za-z0-9._:-]*$' THEN
        RAISE EXCEPTION 'invalid Artifact publication request' USING ERRCODE = '22023';
    END IF;
    PERFORM stateknot.lock_artifact_publication_tenant(p_tenant);
    SELECT * INTO existing FROM stateknot.artifacts a WHERE a.tenant_id = p_tenant
        AND (a.artifact_id = p_artifact OR a.registration_key_digest = p_registration)
        ORDER BY a.artifact_id LIMIT 1;
    IF FOUND THEN
        IF ROW(existing.artifact_id, existing.provenance_run_id, existing.provenance_event_id,
               existing.registration_key_digest, existing.artifact_ref_digest, existing.storage_namespace)
            IS DISTINCT FROM ROW(p_artifact, p_run, p_event, p_registration, p_reference, p_namespace) THEN
            RAISE EXCEPTION 'Artifact publication conflicts with an existing registration' USING ERRCODE = '23505';
        END IF;
        RETURN QUERY SELECT existing.object_key, true;
        RETURN;
    END IF;

    SELECT * INTO pending FROM stateknot.artifact_publications a WHERE a.tenant_id = p_tenant
        AND a.retired_at IS NULL AND (a.artifact_id = p_artifact OR a.registration_key_digest = p_registration)
        ORDER BY a.artifact_id LIMIT 1;
    observed_at := clock_timestamp();
    IF FOUND THEN
        IF ROW(pending.artifact_id, pending.provenance_run_id, pending.provenance_event_id,
               pending.registration_key_digest, pending.artifact_ref_digest, pending.storage_namespace)
            IS DISTINCT FROM ROW(p_artifact, p_run, p_event, p_registration, p_reference, p_namespace) THEN
            RAISE EXCEPTION 'Artifact publication conflicts with a durable intent' USING ERRCODE = '23505';
        END IF;
        IF pending.committed_at IS NOT NULL THEN
            RAISE EXCEPTION 'registered Artifact publication evidence is incomplete' USING ERRCODE = '55000';
        END IF;
        IF observed_at < pending.expires_at THEN
            RETURN QUERY SELECT pending.object_key, false;
            RETURN;
        END IF;
        UPDATE stateknot.artifact_publications a SET retired_at = observed_at
        WHERE a.tenant_id = p_tenant AND a.artifact_id = p_artifact AND a.generation = pending.generation;
    ELSE
        -- An expired generation can now be retired without a replacement.
        -- Its logical identity and registration key still own the original intent.
        SELECT * INTO pending FROM stateknot.artifact_publications a
        WHERE a.tenant_id = p_tenant AND a.artifact_id = p_artifact
        ORDER BY a.generation DESC LIMIT 1;
        IF FOUND AND ROW(pending.provenance_run_id, pending.provenance_event_id,
                        pending.registration_key_digest, pending.artifact_ref_digest,
                        pending.storage_namespace)
            IS DISTINCT FROM ROW(p_run, p_event, p_registration, p_reference, p_namespace) THEN
            RAISE EXCEPTION 'Artifact publication conflicts with a durable intent' USING ERRCODE = '23505';
        END IF;

        SELECT a.artifact_id INTO previous_registration_artifact FROM stateknot.artifact_publications a
        WHERE a.tenant_id = p_tenant AND a.registration_key_digest = p_registration
        ORDER BY a.generation DESC LIMIT 1;
        IF FOUND AND previous_registration_artifact IS DISTINCT FROM p_artifact THEN
            RAISE EXCEPTION 'Artifact registration key belongs to another publication' USING ERRCODE = '23505';
        END IF;
    END IF;

    INSERT INTO stateknot.artifact_publications AS publication
        (tenant_id, artifact_id, provenance_run_id, provenance_event_id, registration_key_digest,
         artifact_ref_digest, storage_namespace, generation, object_key, started_at, expires_at)
    VALUES (p_tenant, p_artifact, p_run, p_event, p_registration, p_reference, p_namespace, p_generation,
            'stateknot/artifacts/v2/' || encode(sha256(convert_to(p_tenant,'UTF8')), 'hex')
                || '/' || p_artifact::text || '/' || p_generation::text,
            observed_at, observed_at + interval '1 hour')
    RETURNING publication.object_key INTO object_key;
    is_registered := false;
    RETURN NEXT;
END;
$$;

CREATE OR REPLACE FUNCTION stateknot.guard_artifact_publication_insert()
RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    claim stateknot.artifact_publications;
BEGIN
    PERFORM stateknot.lock_artifact_publication_tenant(NEW.tenant_id);
    IF NEW.object_key NOT LIKE 'stateknot/artifacts/v2/%' THEN
        IF EXISTS (
            SELECT 1 FROM stateknot.artifact_publications a WHERE a.tenant_id = NEW.tenant_id
            AND (a.artifact_id = NEW.artifact_id OR a.registration_key_digest = NEW.registration_key_digest)
        ) THEN
            RAISE EXCEPTION 'Artifact identity is reserved for managed publication' USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO claim FROM stateknot.artifact_publications a WHERE a.tenant_id = NEW.tenant_id
        AND a.retired_at IS NULL AND (a.artifact_id = NEW.artifact_id OR a.registration_key_digest = NEW.registration_key_digest)
        ORDER BY a.artifact_id LIMIT 1;
    IF NOT FOUND OR ROW(claim.artifact_id, claim.provenance_run_id, claim.provenance_event_id,
          claim.registration_key_digest, claim.artifact_ref_digest, claim.storage_namespace, claim.object_key)
       IS DISTINCT FROM ROW(NEW.artifact_id, NEW.provenance_run_id, NEW.provenance_event_id,
          NEW.registration_key_digest, NEW.artifact_ref_digest, NEW.storage_namespace, NEW.object_key)
       OR sha256(NEW.artifact_ref_bytes) IS DISTINCT FROM NEW.artifact_ref_digest
       OR NEW.object_version IS NULL OR NEW.object_version = 'null'
       OR octet_length(NEW.object_version) NOT BETWEEN 1 AND 1024
       OR NEW.object_version COLLATE "C" !~ '^[!-~]+$'
       OR (claim.committed_at IS NULL AND clock_timestamp() >= claim.expires_at)
       OR (claim.committed_at IS NOT NULL AND (
           NEW.object_version IS DISTINCT FROM claim.committed_version OR NOT EXISTS (
             SELECT 1 FROM stateknot.artifacts a WHERE a.tenant_id = NEW.tenant_id AND a.artifact_id = NEW.artifact_id
             AND a.storage_namespace = NEW.storage_namespace AND a.object_key = NEW.object_key
             AND a.object_version = NEW.object_version))) THEN
        RAISE EXCEPTION 'managed Artifact registration requires its current reserved key and version'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION stateknot.validate_artifact_publication_sweep_scope(
    p_tenant text, p_namespace text, p_limit integer
) RETURNS void
LANGUAGE plpgsql STABLE SET search_path = pg_catalog
AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
        OR p_tenant IS NULL OR octet_length(p_tenant) NOT BETWEEN 1 AND 128
        OR p_tenant COLLATE "C" !~ '^[A-Za-z0-9._:-]+$' OR p_tenant IN ('.', '..')
        OR p_namespace IS NULL OR octet_length(p_namespace) NOT BETWEEN 1 AND 128
        OR p_namespace COLLATE "C" !~ '^[A-Za-z0-9][A-Za-z0-9._:-]*$'
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 64 THEN
        RAISE EXCEPTION 'invalid Artifact publication sweep scope' USING ERRCODE = '22023';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.validate_artifact_publication_sweep_scope(text,text,integer) FROM PUBLIC;

CREATE FUNCTION stateknot.retire_expired_artifact_publications(
    p_tenant text, p_namespace text, p_limit integer
) RETURNS SETOF stateknot.artifact_publications
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    observed_at timestamptz(6);
BEGIN
    PERFORM stateknot.validate_artifact_publication_sweep_scope(p_tenant, p_namespace, p_limit);
    PERFORM stateknot.lock_artifact_publication_tenant(p_tenant);
    observed_at := clock_timestamp();

    RETURN QUERY
    WITH expired AS (
        SELECT a.artifact_id, a.generation
        FROM stateknot.artifact_publications a
        WHERE a.tenant_id = p_tenant AND a.storage_namespace = p_namespace
            AND a.retired_at IS NULL AND a.committed_at IS NULL AND a.expires_at <= observed_at
        ORDER BY a.expires_at, a.artifact_id, a.generation LIMIT p_limit
    ), retired AS (
        UPDATE stateknot.artifact_publications a SET retired_at = observed_at
        FROM expired
        WHERE a.tenant_id = p_tenant
            AND (a.artifact_id, a.generation) = (expired.artifact_id, expired.generation)
        RETURNING a.*
    )
    SELECT retired.* FROM retired ORDER BY retired.retired_at, retired.artifact_id, retired.generation;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.retire_expired_artifact_publications(text,text,integer) FROM PUBLIC;

CREATE FUNCTION stateknot.list_retired_artifact_publications(
    p_tenant text, p_namespace text, p_after_retired_at timestamptz,
    p_after_artifact uuid, p_after_generation uuid, p_limit integer
) RETURNS SETOF stateknot.artifact_publications
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    candidate stateknot.artifact_publications;
BEGIN
    PERFORM stateknot.validate_artifact_publication_sweep_scope(p_tenant, p_namespace, p_limit);
    IF num_nulls(p_after_retired_at, p_after_artifact, p_after_generation) NOT IN (0, 3)
        OR (p_after_retired_at IS NOT NULL AND (
            NOT isfinite(p_after_retired_at)
            OR NOT EXISTS (
                SELECT 1 FROM stateknot.artifact_publications a
                WHERE a.tenant_id = p_tenant AND a.storage_namespace = p_namespace
                  AND (a.artifact_id,a.generation,a.retired_at) =
                      (p_after_artifact,p_after_generation,p_after_retired_at)
            )
        )) THEN
        RAISE EXCEPTION 'invalid Artifact publication sweep continuation' USING ERRCODE = '22023';
    END IF;

    -- The cursor condition is a btree range, including when the plan is reused.
    FOR candidate IN
        (SELECT a.* FROM stateknot.artifact_publications a
         WHERE p_after_retired_at IS NULL AND a.tenant_id = p_tenant AND a.storage_namespace = p_namespace
           AND a.retired_at IS NOT NULL
         ORDER BY a.retired_at, a.artifact_id, a.generation LIMIT p_limit)
        UNION ALL
        (SELECT a.* FROM stateknot.artifact_publications a
         WHERE p_after_retired_at IS NOT NULL AND a.tenant_id = p_tenant AND a.storage_namespace = p_namespace
           AND a.retired_at IS NOT NULL AND (a.retired_at,a.artifact_id,a.generation) >
               (p_after_retired_at,p_after_artifact,p_after_generation)
         ORDER BY a.retired_at, a.artifact_id, a.generation LIMIT p_limit)
        ORDER BY retired_at, artifact_id, generation
    LOOP
        -- Legacy records can predate the managed key contract.
        IF EXISTS (SELECT 1 FROM stateknot.artifacts a WHERE a.storage_namespace = candidate.storage_namespace
                   AND a.object_key = candidate.object_key) THEN
            RAISE EXCEPTION 'retired Artifact generation shares a registered storage locator' USING ERRCODE = '55000';
        END IF;
        RETURN NEXT candidate;
    END LOOP;
END;
$$;
REVOKE ALL ON FUNCTION
    stateknot.list_retired_artifact_publications(text,text,timestamptz,uuid,uuid,integer) FROM PUBLIC;
