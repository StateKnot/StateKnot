-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE stateknot.artifact_publications (
    tenant_id text NOT NULL,
    artifact_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(artifact_id)),
    provenance_run_id uuid NOT NULL,
    provenance_event_id uuid NOT NULL,
    registration_key_digest bytea NOT NULL CHECK (octet_length(registration_key_digest) = 32),
    artifact_ref_digest bytea NOT NULL CHECK (octet_length(artifact_ref_digest) = 32),
    storage_namespace text NOT NULL,
    generation uuid NOT NULL CHECK (stateknot.is_uuid_v7(generation)),
    object_key text NOT NULL UNIQUE,
    started_at timestamptz(6) NOT NULL,
    expires_at timestamptz(6) NOT NULL,
    retired_at timestamptz(6),
    committed_at timestamptz(6),
    committed_version text,
    PRIMARY KEY (tenant_id, artifact_id, generation),
    CONSTRAINT artifact_publications_provenance_fk
        FOREIGN KEY (tenant_id, provenance_run_id, provenance_event_id)
        REFERENCES stateknot.run_events (tenant_id, run_id, event_id) ON DELETE RESTRICT,
    CHECK (isfinite(started_at) AND isfinite(expires_at)
           AND expires_at = started_at + interval '1 hour'),
    CHECK (retired_at IS NULL OR (isfinite(retired_at) AND retired_at >= expires_at)),
    CHECK (committed_at IS NULL OR (isfinite(committed_at)
           AND committed_at >= started_at AND committed_at < expires_at AND retired_at IS NULL)),
    CHECK ((committed_at IS NULL) = (committed_version IS NULL)),
    CHECK (committed_version IS NULL OR (octet_length(committed_version) BETWEEN 1 AND 1024
           AND committed_version COLLATE "C" ~ '^[!-~]+$' AND committed_version <> 'null'))
);
CREATE UNIQUE INDEX artifact_publications_current_identity
    ON stateknot.artifact_publications (tenant_id, artifact_id) WHERE retired_at IS NULL;
CREATE UNIQUE INDEX artifact_publications_current_registration
    ON stateknot.artifact_publications (tenant_id, registration_key_digest) WHERE retired_at IS NULL;
REVOKE ALL ON TABLE stateknot.artifact_publications FROM PUBLIC;

CREATE FUNCTION stateknot.lock_artifact_publication_tenant(p_tenant text)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
        OR p_tenant IS NULL OR octet_length(p_tenant) NOT BETWEEN 1 AND 128
        OR p_tenant COLLATE "C" !~ '^[A-Za-z0-9._:-]+$' OR p_tenant IN ('.', '..') THEN
        RAISE EXCEPTION 'Artifact publication requires a valid tenant and READ COMMITTED'
            USING ERRCODE = '22023';
    END IF;
    -- Hold the same lock for reservation and registry INSERT, including legacy
    -- INSERTs that might otherwise take an identity during publication.
    PERFORM pg_advisory_xact_lock(hashtextextended('stateknot.artifact_publication.v1/' || p_tenant, 0));
END;
$$;
REVOKE ALL ON FUNCTION stateknot.lock_artifact_publication_tenant(text) FROM PUBLIC;

CREATE FUNCTION stateknot.reserve_artifact_publication(
    p_tenant text, p_artifact uuid, p_run uuid, p_event uuid,
    p_registration bytea, p_reference bytea, p_namespace text, p_generation uuid
) RETURNS TABLE (object_key text, is_registered boolean)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    existing stateknot.artifacts;
    pending stateknot.artifact_publications;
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
REVOKE ALL ON FUNCTION stateknot.reserve_artifact_publication(text,uuid,uuid,uuid,bytea,bytea,text,uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.guard_artifact_publication_insert()
RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    claim stateknot.artifact_publications;
BEGIN
    PERFORM stateknot.lock_artifact_publication_tenant(NEW.tenant_id);
    SELECT * INTO claim FROM stateknot.artifact_publications a WHERE a.tenant_id = NEW.tenant_id
        AND a.retired_at IS NULL AND (a.artifact_id = NEW.artifact_id OR a.registration_key_digest = NEW.registration_key_digest)
        ORDER BY a.artifact_id LIMIT 1;
    IF NEW.object_key NOT LIKE 'stateknot/artifacts/v2/%' THEN
        IF FOUND THEN
            RAISE EXCEPTION 'Artifact identity is reserved for managed publication' USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;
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
REVOKE ALL ON FUNCTION stateknot.guard_artifact_publication_insert() FROM PUBLIC;

CREATE FUNCTION stateknot.commit_artifact_publication_insert()
RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    observed_at timestamptz(6) := clock_timestamp();
BEGIN
    IF NEW.object_key NOT LIKE 'stateknot/artifacts/v2/%' THEN
        RETURN NEW;
    END IF;
    -- Only a successful INSERT can mark the claim committed. A conflicting
    -- ON CONFLICT DO NOTHING has no AFTER INSERT event for that row.
    UPDATE stateknot.artifact_publications a
       SET committed_at = observed_at, committed_version = NEW.object_version
     WHERE a.tenant_id = NEW.tenant_id AND a.artifact_id = NEW.artifact_id
       AND a.storage_namespace = NEW.storage_namespace AND a.object_key = NEW.object_key
       AND a.retired_at IS NULL AND a.committed_at IS NULL AND observed_at < a.expires_at;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed Artifact reservation is no longer current' USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.commit_artifact_publication_insert() FROM PUBLIC;

CREATE TRIGGER artifact_publication_before_insert BEFORE INSERT ON stateknot.artifacts
    FOR EACH ROW EXECUTE FUNCTION stateknot.guard_artifact_publication_insert();
CREATE TRIGGER artifact_publication_after_insert AFTER INSERT ON stateknot.artifacts
    FOR EACH ROW EXECUTE FUNCTION stateknot.commit_artifact_publication_insert();
