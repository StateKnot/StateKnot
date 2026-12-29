-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE stateknot.run_archive_receipts (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    operation_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(operation_id)),
    retirement_operation_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(retirement_operation_id)),
    source_authority_digest bytea NOT NULL CHECK (octet_length(source_authority_digest) = 32),
    policy_revision bigint NOT NULL,
    max_hold_records integer NOT NULL CHECK (max_hold_records > 0),
    proof jsonb NOT NULL CHECK (jsonb_typeof(proof) = 'object' AND pg_column_size(proof) <= 16384),
    recorded_at timestamptz(6) NOT NULL CHECK (isfinite(recorded_at)),
    recorded_by text NOT NULL,
    PRIMARY KEY (tenant_id, operation_id),
    FOREIGN KEY (tenant_id, run_id)
        REFERENCES stateknot.run_retirements (tenant_id, run_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, policy_revision)
        REFERENCES stateknot.run_retention_policies (tenant_id, revision) ON DELETE RESTRICT
);
REVOKE ALL ON TABLE stateknot.run_archive_receipts FROM PUBLIC;

CREATE TRIGGER run_archive_receipts_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON stateknot.run_archive_receipts
    FOR EACH STATEMENT EXECUTE FUNCTION stateknot.reject_run_retention_edit();

CREATE OR REPLACE FUNCTION stateknot.require_new_run_retention_operation(p_tenant text, p_operation uuid)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $$
BEGIN
    -- All four ledgers share the tenant lock and the operation namespace.
    IF EXISTS (SELECT 1 FROM stateknot.run_retention_policies
               WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_legal_holds
                   WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_retirements
                   WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_archive_receipts
                   WHERE tenant_id = p_tenant AND operation_id = p_operation) THEN
        RAISE EXCEPTION 'Run retention operation conflicts with a durable receipt'
            USING ERRCODE = '23505';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.require_new_run_retention_operation(text, uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.parse_run_archive_timestamp(p_value text)
RETURNS timestamptz LANGUAGE plpgsql STABLE STRICT SET search_path = pg_catalog
AS $$
DECLARE
    parsed timestamptz;
BEGIN
    IF p_value COLLATE "C" !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[.][0-9]{6}Z$' THEN
        RAISE EXCEPTION 'invalid Run archive proof timestamp' USING ERRCODE = '22023';
    END IF;
    BEGIN
        parsed := p_value::timestamptz;
    EXCEPTION
        WHEN invalid_datetime_format OR datetime_field_overflow THEN
            RAISE EXCEPTION 'invalid Run archive proof timestamp' USING ERRCODE = '22023';
    END;
    IF to_char(parsed AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') <> p_value THEN
        RAISE EXCEPTION 'invalid Run archive proof timestamp' USING ERRCODE = '22023';
    END IF;
    RETURN parsed;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.parse_run_archive_timestamp(text) FROM PUBLIC;

-- This private function scopes the same normalization as RetiredRunBackupEvidence
-- to its own call. The public SECURITY DEFINER functions only configure search_path.
-- Its VOLATILE caller runs it after acquiring both retention locks.
CREATE FUNCTION stateknot.observe_run_archive_authority(p_tenant text, p_run uuid, p_max_hold_records integer)
RETURNS bytea LANGUAGE plpgsql STABLE
SET search_path = pg_catalog
SET TimeZone = 'UTC'
SET DateStyle = 'ISO, YMD'
SET bytea_output = 'hex'
AS $$
DECLARE
    authority_digest bytea;
    hold_digest bytea;
    hold_count bigint := 0;
BEGIN
    SELECT sha256(convert_to(jsonb_build_array(
        to_jsonb(mark), to_jsonb(policy), to_jsonb(run), to_jsonb(admission), to_jsonb(submitted)
    )::text, 'UTF8'))
    INTO authority_digest
    FROM stateknot.run_retirements mark
    JOIN stateknot.run_retention_policies policy
      ON policy.tenant_id = mark.tenant_id AND policy.revision = mark.policy_revision
    JOIN stateknot.runs run
      ON run.tenant_id = mark.tenant_id AND run.run_id = mark.run_id
    LEFT JOIN stateknot.agent_admissions admission
      ON admission.tenant_id = mark.tenant_id AND admission.run_id = mark.run_id
    LEFT JOIN stateknot.agent_submission_keys submitted
      ON submitted.tenant_id = mark.tenant_id AND submitted.run_id = mark.run_id
    WHERE mark.tenant_id = p_tenant AND mark.run_id = p_run;

    IF NOT FOUND THEN
        RAISE EXCEPTION 'Run archive authority is unavailable' USING ERRCODE = '55000';
    END IF;
    FOR hold_digest IN
        SELECT sha256(convert_to(to_jsonb(hold)::text, 'UTF8'))
        FROM stateknot.run_legal_holds hold
        WHERE hold.tenant_id = p_tenant AND hold.run_id = p_run
        ORDER BY hold.hold_id, hold.action
        LIMIT p_max_hold_records::bigint + 1
    LOOP
        hold_count := hold_count + 1;
        IF hold_count > p_max_hold_records THEN
            RAISE EXCEPTION 'Run archive hold history exceeds the observation limit' USING ERRCODE = '55000';
        END IF;
        authority_digest := sha256(authority_digest || hold_digest);
    END LOOP;
    RETURN authority_digest;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.observe_run_archive_authority(text, uuid, integer) FROM PUBLIC;

CREATE FUNCTION stateknot.record_run_archive(
    p_tenant text, p_run uuid, p_operation uuid, p_retirement_operation uuid,
    p_source_authority_digest bytea, p_max_hold_records integer, p_proof jsonb
) RETURNS stateknot.run_archive_receipts
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    receipt stateknot.run_archive_receipts;
    target stateknot.runs;
    mark stateknot.run_retirements;
    policy stateknot.run_retention_policies;
    bucket text;
    object_key text;
    version_id text;
    key_arn text;
    byte_length text;
    current_authority bytea;
    verified_at timestamptz;
    restored_at timestamptz;
    retention_required_until timestamptz;
    retain_until timestamptz;
    observed_at timestamptz;
    string_fields constant text[] := ARRAY[
        'manifest_sha256', 'backup_evidence_sha256', 'bucket', 'bucket_owner', 'key', 'version_id',
        'object_sha256', 'kms_key_arn', 'verified_at', 'restored_at', 'retention_required_until', 'retain_until'
    ];
BEGIN
    PERFORM stateknot.lock_run_retention_tenant(p_tenant, p_operation);
    IF p_run IS NULL OR NOT stateknot.is_uuid_v7(p_run)
        OR p_retirement_operation IS NULL OR NOT stateknot.is_uuid_v7(p_retirement_operation)
        OR p_source_authority_digest IS NULL OR octet_length(p_source_authority_digest) <> 32
        OR p_max_hold_records IS NULL OR p_max_hold_records <= 0
        OR jsonb_typeof(p_proof) IS DISTINCT FROM 'object' OR pg_column_size(p_proof) > 16384 THEN
        RAISE EXCEPTION 'invalid Run archive request' USING ERRCODE = '22023';
    END IF;

    SELECT * INTO receipt FROM stateknot.run_archive_receipts registered
    WHERE registered.tenant_id = p_tenant AND registered.operation_id = p_operation;
    IF FOUND THEN
        IF receipt.run_id IS DISTINCT FROM p_run
            OR receipt.retirement_operation_id IS DISTINCT FROM p_retirement_operation
            OR receipt.source_authority_digest IS DISTINCT FROM p_source_authority_digest
            OR receipt.max_hold_records IS DISTINCT FROM p_max_hold_records
            OR receipt.proof::text COLLATE "C" IS DISTINCT FROM p_proof::text THEN
            RAISE EXCEPTION 'Run archive operation conflicts with its durable receipt' USING ERRCODE = '23505';
        END IF;
        RETURN receipt;
    END IF;
    PERFORM stateknot.require_new_run_retention_operation(p_tenant, p_operation);

    IF (p_proof - string_fields - 'byte_length') <> '{}'::jsonb
        OR jsonb_typeof(p_proof -> 'byte_length') IS DISTINCT FROM 'number'
        OR EXISTS (SELECT 1 FROM unnest(string_fields) AS field(name)
                   WHERE jsonb_typeof(p_proof -> field.name) IS DISTINCT FROM 'string') THEN
        RAISE EXCEPTION 'invalid Run archive proof shape' USING ERRCODE = '22023';
    END IF;
    byte_length := p_proof ->> 'byte_length';
    IF byte_length COLLATE "C" !~ '^[1-9][0-9]{0,18}$' THEN
        RAISE EXCEPTION 'invalid Run archive object length' USING ERRCODE = '22023';
    END IF;
    IF byte_length::numeric > 9223372036854775807 THEN
        RAISE EXCEPTION 'invalid Run archive object length' USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT 1 FROM unnest(ARRAY['manifest_sha256', 'backup_evidence_sha256', 'object_sha256']) AS field(name)
        WHERE (p_proof ->> field.name) COLLATE "C" !~ '^sha256:[0-9a-f]{64}$'
    ) THEN
        RAISE EXCEPTION 'invalid Run archive digest' USING ERRCODE = '22023';
    END IF;

    bucket := p_proof ->> 'bucket';
    object_key := p_proof ->> 'key';
    version_id := p_proof ->> 'version_id';
    key_arn := p_proof ->> 'kms_key_arn';
    IF octet_length(bucket) NOT BETWEEN 3 AND 63
        OR bucket COLLATE "C" !~ '^[a-z0-9]([a-z0-9-]*[a-z0-9])?([.][a-z0-9]([a-z0-9-]*[a-z0-9])?)*$'
        OR (p_proof ->> 'bucket_owner') COLLATE "C" !~ '^[0-9]{12}$'
        OR octet_length(object_key) NOT BETWEEN 1 AND 1024
        OR object_key COLLATE "C" !~ '^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$'
        OR object_key COLLATE "C" ~ '(^|/)[.]{1,2}(/|$)'
        OR octet_length(version_id) NOT BETWEEN 1 AND 1024
        OR version_id = 'null' OR version_id COLLATE "C" !~ '^[!-~]+$'
        OR octet_length(key_arn) > 2048
        OR key_arn COLLATE "C" !~ '^arn:aws:kms:[a-z][a-z0-9-]{0,30}[0-9]:[0-9]{12}:key/[!-~]+$' THEN
        RAISE EXCEPTION 'invalid Run archive object identity' USING ERRCODE = '22023';
    END IF;
    IF bucket COLLATE "C" ~ '^(0|[1-9][0-9]{0,2})([.](0|[1-9][0-9]{0,2})){3}$' THEN
        IF NOT EXISTS (SELECT 1 FROM unnest(string_to_array(bucket, '.')) AS octet(value)
                       WHERE octet.value::integer > 255) THEN
            RAISE EXCEPTION 'invalid Run archive bucket' USING ERRCODE = '22023';
        END IF;
    END IF;

    verified_at := stateknot.parse_run_archive_timestamp(p_proof ->> 'verified_at');
    restored_at := stateknot.parse_run_archive_timestamp(p_proof ->> 'restored_at');
    retention_required_until := stateknot.parse_run_archive_timestamp(p_proof ->> 'retention_required_until');
    retain_until := stateknot.parse_run_archive_timestamp(p_proof ->> 'retain_until');

    SELECT * INTO target FROM stateknot.lock_run_retention_target(p_tenant, p_run);
    SELECT * INTO mark FROM stateknot.run_retirements retirement
    WHERE retirement.tenant_id = p_tenant AND retirement.run_id = p_run;
    IF NOT FOUND OR mark.operation_id IS DISTINCT FROM p_retirement_operation
        OR target.lifecycle_status NOT IN ('succeeded', 'failed', 'cancelled')
        OR target.lease_attempt_id IS NOT NULL OR target.quarantined_at IS NOT NULL
        OR target.unresolved_wait_count <> 0
        OR ROW(target.lifecycle_revision, target.changed_at, target.journal_sequence,
               target.journal_event_id, target.journal_recorded_at, target.journal_digest)
           IS DISTINCT FROM
           ROW(mark.terminal_lifecycle_revision, mark.terminal_at, mark.journal_sequence,
               mark.journal_event_id, mark.journal_recorded_at, mark.journal_digest)
        OR NOT EXISTS (SELECT 1 FROM stateknot.run_events event
                       WHERE event.tenant_id = p_tenant AND event.run_id = p_run
                         AND event.sequence = mark.journal_sequence AND event.event_id = mark.journal_event_id
                         AND event.recorded_at = mark.journal_recorded_at AND event.event_digest = mark.journal_digest) THEN
        RAISE EXCEPTION 'Run archive does not match an eligible retirement' USING ERRCODE = '55000';
    END IF;

    SELECT * INTO policy FROM stateknot.run_retention_policies latest
    WHERE latest.tenant_id = p_tenant ORDER BY latest.revision DESC LIMIT 1;
    IF NOT FOUND OR policy.terminal_age_seconds IS NULL THEN
        RAISE EXCEPTION 'Run archive is disabled by the latest retention policy' USING ERRCODE = '55000';
    END IF;

    -- Bound the hold history before the eligibility scan. The tenant lock
    -- keeps the same hold set stable for both checks.
    current_authority := stateknot.observe_run_archive_authority(p_tenant, p_run, p_max_hold_records);
    IF EXISTS (SELECT 1 FROM stateknot.run_legal_holds placed
               WHERE placed.tenant_id = p_tenant AND placed.run_id = p_run AND placed.action = 'placed'
                 AND NOT EXISTS (SELECT 1 FROM stateknot.run_legal_holds released
                                 WHERE released.tenant_id = placed.tenant_id AND released.run_id = placed.run_id
                                   AND released.hold_id = placed.hold_id AND released.action = 'released'))
        OR EXISTS (SELECT 1 FROM stateknot.child_run_ownership
                   WHERE tenant_id = p_tenant AND (parent_run_id = p_run OR child_run_id = p_run))
        OR EXISTS (SELECT 1 FROM stateknot.graph_frame_stacks
                   WHERE tenant_id = p_tenant AND run_id = p_run AND active_frame_identity_digest IS NOT NULL)
        OR EXISTS (SELECT 1 FROM stateknot.tool_invocations WHERE tenant_id = p_tenant AND run_id = p_run
                     AND current_status IN ('prepared', 'executing', 'unknown'))
        OR EXISTS (SELECT 1 FROM stateknot.model_invocations WHERE tenant_id = p_tenant AND run_id = p_run
                     AND current_status IN ('prepared', 'executing'))
        OR EXISTS (SELECT 1 FROM stateknot.outbox_deliveries WHERE tenant_id = p_tenant AND run_id = p_run
                     AND status IN ('pending', 'delivering', 'retry_scheduled')) THEN
        RAISE EXCEPTION 'Run archive is blocked by a hold or unresolved dependency' USING ERRCODE = '55000';
    END IF;

    IF current_authority IS DISTINCT FROM p_source_authority_digest THEN
        RAISE EXCEPTION 'Run archive source authority changed' USING ERRCODE = '40001';
    END IF;
    observed_at := clock_timestamp();
    IF observed_at < mark.journal_recorded_at
        OR EXTRACT(EPOCH FROM observed_at) - EXTRACT(EPOCH FROM mark.terminal_at) < policy.terminal_age_seconds
        OR verified_at < mark.recorded_at OR verified_at > restored_at OR restored_at > observed_at
        OR observed_at >= retention_required_until OR retention_required_until > retain_until THEN
        RAISE EXCEPTION 'Run archive does not meet the current temporal preconditions' USING ERRCODE = '55000';
    END IF;

    INSERT INTO stateknot.run_archive_receipts
        (tenant_id, run_id, operation_id, retirement_operation_id, source_authority_digest,
         policy_revision, max_hold_records, proof, recorded_at, recorded_by)
        VALUES (p_tenant, p_run, p_operation, p_retirement_operation, p_source_authority_digest,
                policy.revision, p_max_hold_records, p_proof, observed_at, session_user)
        RETURNING * INTO receipt;
    RETURN receipt;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.record_run_archive(text, uuid, uuid, uuid, bytea, integer, jsonb) FROM PUBLIC;

CREATE FUNCTION stateknot.get_run_archive_receipt(p_tenant text, p_operation uuid)
RETURNS SETOF stateknot.run_archive_receipts
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $$
    SELECT registered.*
    FROM stateknot.run_archive_receipts registered
    WHERE registered.tenant_id = p_tenant AND registered.operation_id = p_operation
$$;
REVOKE ALL ON FUNCTION stateknot.get_run_archive_receipt(text, uuid) FROM PUBLIC;
