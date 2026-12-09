-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE stateknot.run_archive_artifact_receipts (
    tenant_id text NOT NULL,
    operation_id uuid NOT NULL,
    run_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(run_id)),
    policy_revision bigint NOT NULL CHECK (policy_revision > 0),
    proof jsonb NOT NULL CHECK (jsonb_typeof(proof) = 'object'),
    recorded_at timestamptz(6) NOT NULL CHECK (isfinite(recorded_at)),
    recorded_by text NOT NULL,
    PRIMARY KEY (tenant_id, operation_id),
    FOREIGN KEY (tenant_id, operation_id)
        REFERENCES stateknot.run_archive_receipts (tenant_id, operation_id) ON DELETE RESTRICT
);
REVOKE ALL ON TABLE stateknot.run_archive_artifact_receipts FROM PUBLIC;
CREATE TRIGGER run_archive_artifact_receipts_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON stateknot.run_archive_artifact_receipts
    FOR EACH STATEMENT EXECUTE FUNCTION stateknot.reject_run_retention_edit();

CREATE FUNCTION stateknot.guard_artifact_archive_lineage_write()
RETURNS trigger LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
BEGIN
    -- Direct inserts into the lineage table participate in the same tenant fence as
    -- registry inserts. Normal registrations already hold this lock.
    PERFORM stateknot.lock_artifact_publication_tenant(NEW.tenant_id);
    RETURN NEW;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.guard_artifact_archive_lineage_write() FROM PUBLIC;
CREATE TRIGGER artifact_archive_lineage_before_insert BEFORE INSERT ON stateknot.artifact_parents
    FOR EACH ROW EXECUTE FUNCTION stateknot.guard_artifact_archive_lineage_write();

-- The v1 backup inventory hashes a canonical JSON tuple. ArtifactRef bytes are
-- already canonical. The remaining tuple elements are strings or JSON null.
CREATE FUNCTION stateknot.run_archive_artifact_registration_digest(p_artifact stateknot.artifacts)
RETURNS bytea LANGUAGE sql STABLE STRICT SET search_path = pg_catalog
AS $$
SELECT sha256(convert_to('stateknot-retired-run-artifact-registration-v1', 'UTF8') || decode('00','hex')
    || convert_to('[' || convert_from(p_artifact.artifact_ref_bytes,'UTF8')
        || ',' || to_json('sha256:' || encode(p_artifact.registration_key_digest,'hex'))::text
        || ',' || to_json(to_char(p_artifact.registered_at AT TIME ZONE 'UTC',
                                  'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'))::text
        || ',' || to_json(p_artifact.storage_namespace)::text
        || ',' || to_json(p_artifact.object_key)::text
        || ',' || coalesce(to_json(p_artifact.object_version)::text,'null')
        || ',' || coalesce(to_json(p_artifact.object_etag)::text,'null') || ']', 'UTF8'))
$$;
REVOKE ALL ON FUNCTION stateknot.run_archive_artifact_registration_digest(stateknot.artifacts) FROM PUBLIC;

-- Called while holding the publication lock. Bound both the claimed list and
-- each persisted set before computing the closure over the checked IDs.
CREATE FUNCTION stateknot.validate_run_archive_artifact_objects(p_tenant text, p_run uuid, p_objects jsonb)
RETURNS numeric LANGUAGE plpgsql STABLE SET search_path = pg_catalog
AS $$
DECLARE
    entry jsonb;
    string_fields constant text[] := ARRAY['artifact_id','content_sha256','registration_sha256','key','version_id'];
    ids uuid[];
    roots uuid[];
    object_id uuid;
    previous_id uuid;
    artifact stateknot.artifacts;
    parents uuid[];
    total_bytes numeric := 0;
    covered_count bigint;
BEGIN
    IF jsonb_typeof(p_objects) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'invalid Artifact archive object list' USING ERRCODE = '22023';
    END IF;
    IF jsonb_array_length(p_objects) > 4096 THEN
        RAISE EXCEPTION 'Artifact archive object limit exceeded' USING ERRCODE = '22023';
    END IF;
    -- Validate the bounded proof before reading any large registry records.
    FOR entry IN SELECT value FROM jsonb_array_elements(p_objects) LOOP
        IF jsonb_typeof(entry) IS DISTINCT FROM 'object'
            OR (entry - string_fields - 'byte_length') <> '{}'::jsonb
            OR jsonb_typeof(entry -> 'byte_length') IS DISTINCT FROM 'number'
            OR EXISTS (SELECT 1 FROM unnest(string_fields) AS field(name)
                WHERE jsonb_typeof(entry -> field.name) IS DISTINCT FROM 'string')
            OR (entry ->> 'artifact_id') COLLATE "C" !~ '^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'
            OR (entry ->> 'content_sha256') COLLATE "C" !~ '^sha256:[0-9a-f]{64}$'
            OR (entry ->> 'registration_sha256') COLLATE "C" !~ '^sha256:[0-9a-f]{64}$'
            OR (entry ->> 'byte_length') COLLATE "C" !~ '^(0|[1-9][0-9]{0,18})$'
            OR octet_length(entry ->> 'key') NOT BETWEEN 1 AND 1024
            OR (entry ->> 'key') COLLATE "C" !~ '^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$'
            OR (entry ->> 'key') COLLATE "C" ~ '(^|/)[.]{1,2}(/|$)'
            OR octet_length(entry ->> 'version_id') NOT BETWEEN 1 AND 1024
            OR (entry ->> 'version_id') COLLATE "C" !~ '^[!-~]+$' OR entry ->> 'version_id' = 'null' THEN
            RAISE EXCEPTION 'invalid archived Artifact object' USING ERRCODE = '22023';
        END IF;
        object_id := (entry ->> 'artifact_id')::uuid;
        IF object_id <= previous_id THEN
            RAISE EXCEPTION 'Artifact archive IDs must be unique and ordered' USING ERRCODE = '22023';
        END IF;
        previous_id := object_id;
        total_bytes := total_bytes + (entry ->> 'byte_length')::numeric;
    END LOOP;

    ids := ARRAY(SELECT (value ->> 'artifact_id')::uuid FROM jsonb_array_elements(p_objects));
    roots := ARRAY(
        SELECT a.artifact_id FROM stateknot.artifacts a
         WHERE a.tenant_id = p_tenant AND a.provenance_run_id = p_run
         ORDER BY a.provenance_event_id, a.artifact_id LIMIT 4097
    );
    IF cardinality(roots) > 4096 OR NOT roots <@ ids THEN
        RAISE EXCEPTION 'Artifact archive source roots changed or exceed the limit' USING ERRCODE = '40001';
    END IF;
    IF (SELECT sum(found.artifact_ref_byte_length::bigint)
          FROM unnest(ids) AS claimed(id)
          CROSS JOIN LATERAL (
              SELECT a.artifact_ref_byte_length FROM stateknot.artifacts a
               WHERE a.tenant_id=p_tenant AND a.artifact_id=claimed.id LIMIT 1
          ) found) > 67108864 THEN
        RAISE EXCEPTION 'Artifact archive source metadata exceeds the byte limit' USING ERRCODE = '55000';
    END IF;
    FOR entry IN SELECT value FROM jsonb_array_elements(p_objects) LOOP
        object_id := (entry ->> 'artifact_id')::uuid;
        SELECT * INTO artifact FROM stateknot.artifacts a
         WHERE a.tenant_id = p_tenant AND a.artifact_id = object_id;
        IF NOT FOUND OR (entry ->> 'byte_length')::numeric <> artifact.content_byte_length
            OR entry ->> 'content_sha256' <> 'sha256:' || encode(artifact.content_digest,'hex')
            OR sha256(artifact.artifact_ref_bytes) IS DISTINCT FROM artifact.artifact_ref_digest
            OR entry ->> 'registration_sha256' <> 'sha256:'
                || encode(stateknot.run_archive_artifact_registration_digest(artifact),'hex') THEN
            RAISE EXCEPTION 'Artifact archive registry evidence changed' USING ERRCODE = '40001';
        END IF;
        parents := ARRAY(
            SELECT p.parent_artifact_id FROM stateknot.artifact_parents p
             WHERE p.tenant_id = p_tenant AND p.artifact_id = object_id
             ORDER BY p.parent_artifact_id LIMIT 33
        );
        IF cardinality(parents) > 32 OR NOT parents <@ ids
            OR (convert_from(artifact.artifact_ref_bytes,'UTF8')::jsonb -> 'parents')
                IS DISTINCT FROM to_jsonb(parents) THEN
            RAISE EXCEPTION 'Artifact archive parent evidence changed' USING ERRCODE = '40001';
        END IF;
    END LOOP;

    -- Every edge leading out of the supplied set was checked above. UNION
    -- visits at most 4,096 distinct IDs and rejects extra disconnected objects.
    WITH RECURSIVE reachable(id) AS (
        SELECT unnest(roots)
        UNION
        SELECT parent.parent_artifact_id FROM reachable r
         CROSS JOIN LATERAL (
             SELECT p.parent_artifact_id FROM stateknot.artifact_parents p
              WHERE p.tenant_id=p_tenant AND p.artifact_id=r.id
              ORDER BY p.parent_artifact_id LIMIT 32
         ) parent
    )
    SELECT count(*) INTO covered_count FROM reachable;
    IF covered_count <> cardinality(ids) THEN
        RAISE EXCEPTION 'Artifact archive includes objects outside the parent closure' USING ERRCODE = '40001';
    END IF;
    RETURN total_bytes;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.validate_run_archive_artifact_objects(text,uuid,jsonb) FROM PUBLIC;

CREATE FUNCTION stateknot.record_run_archive_artifacts(p_tenant text, p_run uuid, p_operation uuid, p_proof jsonb)
RETURNS stateknot.run_archive_artifact_receipts
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    receipt stateknot.run_archive_artifact_receipts;
    archive stateknot.run_archive_receipts;
    target stateknot.runs;
    mark stateknot.run_retirements;
    policy stateknot.run_retention_policies;
    verified_at timestamptz;
    required_until timestamptz;
    retained_until timestamptz;
    observed_at timestamptz;
    total_bytes numeric;
    string_fields constant text[] := ARRAY[
        'manifest_sha256','backup_evidence_sha256','inventory_sha256','bucket','bucket_owner',
        'kms_key_arn','verified_at','retention_required_until'
    ];
BEGIN
    PERFORM stateknot.lock_run_retention_tenant(p_tenant, p_operation);
    IF p_run IS NULL OR NOT stateknot.is_uuid_v7(p_run)
        OR jsonb_typeof(p_proof) IS DISTINCT FROM 'object' OR octet_length(p_proof::text) > 10485760 THEN
        RAISE EXCEPTION 'invalid Artifact archive proof' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO receipt FROM stateknot.run_archive_artifact_receipts r
     WHERE r.tenant_id = p_tenant AND r.operation_id = p_operation;
    IF FOUND THEN
        IF receipt.run_id IS DISTINCT FROM p_run OR receipt.proof::text COLLATE "C" IS DISTINCT FROM p_proof::text THEN
            RAISE EXCEPTION 'Artifact archive operation conflicts with its durable receipt' USING ERRCODE = '23505';
        END IF;
        RETURN receipt;
    END IF;
    IF (p_proof - string_fields - 'retain_until' - 'total_bytes' - 'objects') <> '{}'::jsonb
        OR EXISTS (SELECT 1 FROM unnest(string_fields) AS field(name)
            WHERE jsonb_typeof(p_proof -> field.name) IS DISTINCT FROM 'string')
        OR EXISTS (SELECT 1 FROM unnest(ARRAY['manifest_sha256','backup_evidence_sha256','inventory_sha256']) AS field(name)
            WHERE (p_proof ->> field.name) COLLATE "C" !~ '^sha256:[0-9a-f]{64}$')
        OR octet_length(p_proof ->> 'bucket') NOT BETWEEN 3 AND 63
        OR (p_proof ->> 'bucket') COLLATE "C" !~ '^[a-z0-9]([a-z0-9-]*[a-z0-9])?([.][a-z0-9]([a-z0-9-]*[a-z0-9])?)*$'
        OR (p_proof ->> 'bucket_owner') COLLATE "C" !~ '^[0-9]{12}$'
        OR octet_length(p_proof ->> 'kms_key_arn') > 2048
        OR (p_proof ->> 'kms_key_arn') COLLATE "C" !~ '^arn:aws:kms:[a-z][a-z0-9-]{0,30}[0-9]:[0-9]{12}:key/[!-~]+$'
        OR jsonb_typeof(p_proof -> 'objects') IS DISTINCT FROM 'array'
        OR jsonb_typeof(p_proof -> 'total_bytes') IS DISTINCT FROM 'number'
        OR (p_proof ->> 'total_bytes') COLLATE "C" !~ '^(0|[1-9][0-9]{0,19})$' THEN
        RAISE EXCEPTION 'invalid Artifact archive proof fields' USING ERRCODE = '22023';
    END IF;
    IF jsonb_array_length(p_proof -> 'objects') > 4096
        OR (p_proof ->> 'total_bytes')::numeric > 18446744073709551615
        OR jsonb_typeof(p_proof -> 'retain_until') IS DISTINCT FROM
           (CASE WHEN jsonb_array_length(p_proof -> 'objects') = 0 THEN 'null' ELSE 'string' END) THEN
        RAISE EXCEPTION 'invalid Artifact archive size or retention' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO archive FROM stateknot.run_archive_receipts r
     WHERE r.tenant_id = p_tenant AND r.operation_id = p_operation AND r.run_id = p_run;
    IF NOT FOUND OR (archive.proof ->> 'manifest_sha256') IS DISTINCT FROM (p_proof ->> 'manifest_sha256')
        OR (archive.proof ->> 'backup_evidence_sha256') IS DISTINCT FROM (p_proof ->> 'backup_evidence_sha256')
        OR (archive.proof ->> 'retention_required_until') IS DISTINCT FROM (p_proof ->> 'retention_required_until') THEN
        RAISE EXCEPTION 'Artifact archive does not match the exact database archive' USING ERRCODE = '40001';
    END IF;

    PERFORM stateknot.lock_artifact_publication_tenant(p_tenant);
    SELECT * INTO target FROM stateknot.lock_run_retention_target(p_tenant, p_run);
    SELECT * INTO mark FROM stateknot.run_retirements r WHERE r.tenant_id = p_tenant AND r.run_id = p_run;
    IF NOT FOUND OR mark.operation_id IS DISTINCT FROM archive.retirement_operation_id
        OR target.lifecycle_status NOT IN ('succeeded','failed','cancelled')
        OR target.lease_attempt_id IS NOT NULL OR target.quarantined_at IS NOT NULL OR target.unresolved_wait_count <> 0
        OR ROW(target.lifecycle_revision,target.changed_at,target.journal_sequence,
               target.journal_event_id,target.journal_recorded_at,target.journal_digest)
            IS DISTINCT FROM ROW(mark.terminal_lifecycle_revision,mark.terminal_at,mark.journal_sequence,
                                 mark.journal_event_id,mark.journal_recorded_at,mark.journal_digest) THEN
        RAISE EXCEPTION 'Artifact archive requires the exact retained terminal Run' USING ERRCODE = '55000';
    END IF;
    SELECT * INTO policy FROM stateknot.run_retention_policies p
     WHERE p.tenant_id = p_tenant ORDER BY p.revision DESC LIMIT 1;
    IF NOT FOUND OR policy.terminal_age_seconds IS NULL OR policy.revision <> archive.policy_revision
        OR stateknot.observe_run_archive_authority(p_tenant, p_run, least(archive.max_hold_records,4096))
            IS DISTINCT FROM archive.source_authority_digest THEN
        RAISE EXCEPTION 'Artifact archive source retention authority changed' USING ERRCODE = '40001';
    END IF;
    IF EXISTS (SELECT 1 FROM stateknot.child_run_ownership
               WHERE tenant_id=p_tenant AND (parent_run_id=p_run OR child_run_id=p_run))
        OR EXISTS (SELECT 1 FROM stateknot.graph_frame_stacks
                   WHERE tenant_id=p_tenant AND run_id=p_run AND active_frame_identity_digest IS NOT NULL)
        OR EXISTS (SELECT 1 FROM stateknot.tool_invocations WHERE tenant_id=p_tenant AND run_id=p_run
                   AND current_status IN ('prepared','executing','unknown'))
        OR EXISTS (SELECT 1 FROM stateknot.model_invocations WHERE tenant_id=p_tenant AND run_id=p_run
                   AND current_status IN ('prepared','executing'))
        OR EXISTS (SELECT 1 FROM stateknot.outbox_deliveries WHERE tenant_id=p_tenant AND run_id=p_run
                   AND status IN ('pending','delivering','retry_scheduled')) THEN
        RAISE EXCEPTION 'Artifact archive is blocked by unresolved Run dependencies' USING ERRCODE = '55000';
    END IF;
    total_bytes := stateknot.validate_run_archive_artifact_objects(p_tenant, p_run, p_proof -> 'objects');
    IF total_bytes IS DISTINCT FROM (p_proof ->> 'total_bytes')::numeric THEN
        RAISE EXCEPTION 'Artifact archive bytes do not match its object list' USING ERRCODE = '22023';
    END IF;

    verified_at := stateknot.parse_run_archive_timestamp(p_proof ->> 'verified_at');
    required_until := stateknot.parse_run_archive_timestamp(p_proof ->> 'retention_required_until');
    retained_until := stateknot.parse_run_archive_timestamp(p_proof ->> 'retain_until');
    observed_at := clock_timestamp();
    IF verified_at < mark.recorded_at OR verified_at > observed_at
        OR observed_at >= required_until
        OR required_until > stateknot.parse_run_archive_timestamp(archive.proof ->> 'retain_until')
        OR retained_until < required_until
        OR EXTRACT(EPOCH FROM observed_at) - EXTRACT(EPOCH FROM mark.terminal_at) < policy.terminal_age_seconds THEN
        RAISE EXCEPTION 'Artifact archive does not meet current temporal preconditions' USING ERRCODE = '55000';
    END IF;

    INSERT INTO stateknot.run_archive_artifact_receipts
        (tenant_id, operation_id, run_id, policy_revision, proof, recorded_at, recorded_by)
    VALUES (p_tenant, p_operation, p_run, policy.revision, p_proof, observed_at, session_user)
    RETURNING * INTO receipt;
    RETURN receipt;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.record_run_archive_artifacts(text,uuid,uuid,jsonb) FROM PUBLIC;

CREATE FUNCTION stateknot.get_run_archive_artifact_receipt(p_tenant text, p_operation uuid)
RETURNS SETOF stateknot.run_archive_artifact_receipts
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $$
    SELECT r.* FROM stateknot.run_archive_artifact_receipts r
     WHERE r.tenant_id = p_tenant AND r.operation_id = p_operation
$$;
REVOKE ALL ON FUNCTION stateknot.get_run_archive_artifact_receipt(text,uuid) FROM PUBLIC;
