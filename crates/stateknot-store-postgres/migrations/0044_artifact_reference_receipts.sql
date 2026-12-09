-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE stateknot.artifact_reference_owners (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    owner_kind text NOT NULL,
    owner_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(owner_id)),
    owner_revision numeric(20, 0) NOT NULL,
    owner_digest bytea NOT NULL CHECK (octet_length(owner_digest) = 32),
    pin_count integer NOT NULL CHECK (pin_count BETWEEN 0 AND 1048576),
    PRIMARY KEY (tenant_id, run_id, owner_kind, owner_id, owner_revision),
    FOREIGN KEY (tenant_id, run_id) REFERENCES stateknot.runs (tenant_id, run_id) ON DELETE RESTRICT,
    CHECK (owner_revision BETWEEN 0 AND 18446744073709551615),
    CHECK (CASE owner_kind
        WHEN 'agent_admission' THEN owner_id = run_id AND owner_revision = 0
        WHEN 'model_intent' THEN owner_revision = 0
        WHEN 'model_result' THEN owner_revision BETWEEN 1 AND 9223372036854775807
        WHEN 'tool_result' THEN owner_revision BETWEEN 1 AND 9223372036854775807
        WHEN 'run_succeeded' THEN owner_id = run_id AND owner_revision > 0
        ELSE false
    END)
);

CREATE TABLE stateknot.artifact_reference_pins (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    owner_kind text NOT NULL,
    owner_id uuid NOT NULL,
    owner_revision numeric(20, 0) NOT NULL,
    target_tenant_id text NOT NULL CHECK (
        octet_length(target_tenant_id) BETWEEN 1 AND 128
        AND target_tenant_id COLLATE "C" ~ '^[A-Za-z0-9._:-]+$'
        AND target_tenant_id NOT IN ('.', '..')
    ),
    artifact_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(artifact_id)),
    reference_digest bytea NOT NULL CHECK (octet_length(reference_digest) = 32),
    PRIMARY KEY (
        tenant_id, run_id, owner_kind, owner_id, owner_revision,
        target_tenant_id, artifact_id, reference_digest
    ),
    FOREIGN KEY (tenant_id, run_id, owner_kind, owner_id, owner_revision)
        REFERENCES stateknot.artifact_reference_owners
            (tenant_id, run_id, owner_kind, owner_id, owner_revision) ON DELETE RESTRICT
);
-- A reference may predate registration, and its declared target may belong to a different tenant.
CREATE INDEX artifact_reference_pins_target
    ON stateknot.artifact_reference_pins (target_tenant_id, artifact_id);
REVOKE ALL ON TABLE stateknot.artifact_reference_owners, stateknot.artifact_reference_pins FROM PUBLIC;

CREATE FUNCTION stateknot.record_artifact_references(
    p_tenant text, p_run uuid, p_kind text, p_owner uuid, p_revision text, p_digest bytea,
    p_targets text[], p_artifacts uuid[], p_references bytea[]
) RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    revision_number numeric(20, 0);
    invocation_revision bigint;
    source_digest bytea;
    reference_count integer := cardinality(p_targets);
BEGIN
    IF p_revision IS NULL OR p_revision COLLATE "C" !~ '^(0|[1-9][0-9]{0,19})$'
        OR octet_length(p_digest) IS DISTINCT FROM 32
        OR reference_count IS NULL OR reference_count > 1048576
        OR cardinality(p_artifacts) IS DISTINCT FROM reference_count
        OR cardinality(p_references) IS DISTINCT FROM reference_count
        OR array_ndims(p_targets) > 1 OR array_ndims(p_artifacts) > 1
        OR array_ndims(p_references) > 1 THEN
        RAISE EXCEPTION 'invalid Artifact reference receipt' USING ERRCODE = '22023';
    END IF;
    revision_number := p_revision::numeric;

    CASE p_kind
        WHEN 'agent_admission' THEN
            SELECT a.admission_digest INTO source_digest
            FROM stateknot.agent_admissions a
            WHERE a.tenant_id = p_tenant AND a.run_id = p_run
                AND p_owner = p_run AND revision_number = 0;
        WHEN 'model_intent' THEN
            SELECT m.intent_digest INTO source_digest
            FROM stateknot.model_invocations m
            WHERE m.tenant_id = p_tenant AND m.run_id = p_run
                AND m.invocation_id = p_owner AND revision_number = 0;
        WHEN 'model_result' THEN
            invocation_revision := revision_number::bigint;
            SELECT m.record_digest INTO source_digest
            FROM stateknot.model_invocation_revisions m
            WHERE m.tenant_id = p_tenant AND m.run_id = p_run AND m.invocation_id = p_owner
                AND m.revision = invocation_revision AND m.status = 'committed';
        WHEN 'tool_result' THEN
            invocation_revision := revision_number::bigint;
            SELECT t.record_digest INTO source_digest
            FROM stateknot.tool_invocation_revisions t
            WHERE t.tenant_id = p_tenant AND t.run_id = p_run AND t.invocation_id = p_owner
                AND t.revision = invocation_revision AND t.status = 'committed';
        WHEN 'run_succeeded' THEN
            SELECT sha256(r.lifecycle_bytes) INTO source_digest
            FROM stateknot.runs r
            WHERE r.tenant_id = p_tenant AND r.run_id = p_run
                AND p_owner = p_run AND r.lifecycle_revision = revision_number
                AND r.lifecycle_status = 'succeeded';
        ELSE
            RAISE EXCEPTION 'unknown Artifact reference owner kind' USING ERRCODE = '22023';
    END CASE;
    IF source_digest IS DISTINCT FROM p_digest THEN
        RAISE EXCEPTION 'Artifact reference owner does not match the persisted source'
            USING ERRCODE = '23514';
    END IF;

    INSERT INTO stateknot.artifact_reference_owners (
        tenant_id, run_id, owner_kind, owner_id, owner_revision, owner_digest, pin_count
    ) VALUES (p_tenant, p_run, p_kind, p_owner, revision_number, p_digest, reference_count)
    ON CONFLICT (tenant_id, run_id, owner_kind, owner_id, owner_revision) DO NOTHING;
    IF FOUND THEN
        INSERT INTO stateknot.artifact_reference_pins (
            tenant_id, run_id, owner_kind, owner_id, owner_revision,
            target_tenant_id, artifact_id, reference_digest
        )
        SELECT p_tenant, p_run, p_kind, p_owner, revision_number,
               refs.target_tenant, refs.artifact, refs.reference_digest
        FROM unnest(p_targets, p_artifacts, p_references)
            AS refs(target_tenant, artifact, reference_digest);
        RETURN;
    END IF;

    -- The count plus set containment requires an exact replay, including when the input is empty.
    IF NOT EXISTS (
        SELECT 1 FROM stateknot.artifact_reference_owners o
        WHERE (o.tenant_id, o.run_id, o.owner_kind, o.owner_id, o.owner_revision) =
              (p_tenant, p_run, p_kind, p_owner, revision_number)
            AND o.owner_digest = p_digest AND o.pin_count = reference_count
    ) OR reference_count <> (
        SELECT count(*) FROM stateknot.artifact_reference_pins p
        WHERE (p.tenant_id, p.run_id, p.owner_kind, p.owner_id, p.owner_revision) =
              (p_tenant, p_run, p_kind, p_owner, revision_number)
    ) OR EXISTS (
        SELECT p.target_tenant_id, p.artifact_id, p.reference_digest
        FROM stateknot.artifact_reference_pins p
        WHERE (p.tenant_id, p.run_id, p.owner_kind, p.owner_id, p.owner_revision) =
              (p_tenant, p_run, p_kind, p_owner, revision_number)
        EXCEPT
        SELECT * FROM unnest(p_targets, p_artifacts, p_references)
    ) THEN
        RAISE EXCEPTION 'Artifact reference receipt conflicts with the existing receipt'
            USING ERRCODE = '23505';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION
    stateknot.record_artifact_references(text, uuid, text, uuid, text, bytea, text[], uuid[], bytea[])
    FROM PUBLIC;
