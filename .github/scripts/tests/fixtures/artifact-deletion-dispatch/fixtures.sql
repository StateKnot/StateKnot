-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

SET client_min_messages = warning;
CREATE TABLE public.r2_dispatch_fixture (
    tenant text NOT NULL,
    run_id uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010001',
    event_id uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010002',
    artifact_id uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010003',
    old_generation uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010004',
    new_generation uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010005',
    archive_op uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010006',
    retire_op uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010007',
    policy_op uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010008',
    deletion_op uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010009',
    second_legacy_op uuid,
    hold_op uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010010',
    policy_change_op uuid NOT NULL DEFAULT '018c0000-0000-7000-8000-000000010011',
    namespace text NOT NULL DEFAULT 'dispatch-source',
    bucket text NOT NULL DEFAULT 'stateknot-r2-publications-fixture',
    region text NOT NULL DEFAULT 'us-east-1',
    bucket_owner text NOT NULL DEFAULT '123456789012',
    old_version text NOT NULL DEFAULT 'old+/version=',
    replacement_version text NOT NULL DEFAULT 'live+/version=',
    artifact_bytes bytea NOT NULL DEFAULT convert_to('fixture artifact bytes', 'UTF8'),
    old_key text,
    new_key text,
    archived_authority bytea,
    database_proof jsonb,
    artifact_proof jsonb,
    PRIMARY KEY (tenant,run_id)
);
INSERT INTO public.r2_dispatch_fixture(tenant) VALUES
    ('dispatch-main'), ('dispatch-other'), ('dispatch-fresh'), ('dispatch-cold');
INSERT INTO public.r2_dispatch_fixture
    (tenant, run_id, event_id, artifact_id, old_generation, new_generation, archive_op, retire_op, deletion_op, second_legacy_op)
VALUES
    ('dispatch-cold', '018c0000-0000-7000-8000-000000020001', '018c0000-0000-7000-8000-000000020002',
     '018c0000-0000-7000-8000-000000020003', '018c0000-0000-7000-8000-000000020004',
     '018c0000-0000-7000-8000-000000020005', '018c0000-0000-7000-8000-000000020006',
     '018c0000-0000-7000-8000-000000020007', '018c0000-0000-7000-8000-000000000009',
     '018c0000-0000-7000-8000-00000000000a');

INSERT INTO stateknot.runs (
    tenant_id, run_id, thread_id, invocation_id, lifecycle_bytes, lifecycle_revision,
    lifecycle_status, admitted_at, changed_at, journal_sequence, journal_event_id,
    journal_recorded_at, journal_digest
)
SELECT tenant, run_id, run_id, run_id, convert_to('{}','UTF8'), 1, 'succeeded',
       '2024-01-01 00:00:00+00', '2024-01-01 00:00:00+00', 1, event_id,
       '2024-01-01 00:00:01+00', sha256(uuid_send(event_id))
FROM public.r2_dispatch_fixture;

INSERT INTO stateknot.run_events (
    tenant_id, run_id, sequence, event_id, recorded_at, source_kind, event_kind,
    schema_id, schema_version, schema_digest, payload_bytes, payload_digest,
    intent_digest, event_digest
)
SELECT r.tenant_id, r.run_id, r.journal_sequence, r.journal_event_id,
       r.journal_recorded_at, 'control_plane', 'sql-fixture', 'urn:stateknot:sql-fixture',
       '1.0.0', sha256(convert_to('schema','UTF8')), convert_to('{}','UTF8'),
       sha256(convert_to('{}','UTF8')), sha256(convert_to('intent','UTF8')), r.journal_digest
FROM stateknot.runs r JOIN public.r2_dispatch_fixture f ON (f.tenant, f.run_id) = (r.tenant_id, r.run_id);

DO $fixture$
DECLARE
    fixture public.r2_dispatch_fixture;
    canonical_reference constant bytea := convert_to('{"parents":[]}', 'UTF8');
    registration_digest bytea;
    reference_digest constant bytea := sha256(canonical_reference);
    key text;
BEGIN
    FOR fixture IN SELECT * FROM public.r2_dispatch_fixture ORDER BY tenant LOOP
        registration_digest := sha256(uuid_send(fixture.run_id));
        SELECT object_key INTO STRICT key FROM stateknot.reserve_artifact_publication(
            fixture.tenant, fixture.artifact_id, fixture.run_id, fixture.event_id,
            registration_digest, reference_digest, fixture.namespace, fixture.old_generation);
        UPDATE public.r2_dispatch_fixture SET old_key = key WHERE (tenant,run_id)=(fixture.tenant,fixture.run_id);
        -- Model an expired durable reservation without waiting an hour.
        UPDATE stateknot.artifact_publications
           SET started_at = '2024-01-02 00:00:00+00', expires_at = '2024-01-02 01:00:00+00'
         WHERE (tenant_id,artifact_id,generation) =
               (fixture.tenant,fixture.artifact_id,fixture.old_generation);
        PERFORM * FROM stateknot.retire_expired_artifact_publications(fixture.tenant,fixture.namespace,1);
        SELECT object_key INTO STRICT key FROM stateknot.reserve_artifact_publication(
            fixture.tenant, fixture.artifact_id, fixture.run_id, fixture.event_id,
            registration_digest, reference_digest, fixture.namespace, fixture.new_generation);
        UPDATE public.r2_dispatch_fixture SET new_key = key WHERE (tenant,run_id)=(fixture.tenant,fixture.run_id);
        INSERT INTO stateknot.artifacts
            (tenant_id, artifact_id, registration_key_digest, artifact_ref_digest, artifact_ref_bytes,
             content_byte_length, content_digest, provenance_run_id, provenance_event_id,
             storage_namespace, object_key, object_version, registered_at)
        VALUES (fixture.tenant, fixture.artifact_id, registration_digest, reference_digest,
                canonical_reference, octet_length(fixture.artifact_bytes), sha256(fixture.artifact_bytes),
                fixture.run_id, fixture.event_id, fixture.namespace, key, fixture.replacement_version,
                clock_timestamp());
    END LOOP;
END;
$fixture$;
GRANT USAGE ON SCHEMA stateknot TO
    r2_dispatch_operator, r2_dispatch_archiver, r2_dispatch_sender,
    r2_dispatch_observer, r2_dispatch_unprivileged;
GRANT SELECT ON public.r2_dispatch_fixture TO
    r2_dispatch_operator, r2_dispatch_archiver, r2_dispatch_sender,
    r2_dispatch_observer, r2_dispatch_unprivileged;
GRANT EXECUTE ON FUNCTION
    stateknot.put_run_retention_policy(text,uuid,bigint,integer),
    stateknot.place_run_legal_hold(text,uuid,uuid),
    stateknot.release_run_legal_hold(text,uuid,uuid,uuid),
    stateknot.retire_run(text,uuid,uuid,bigint)
TO r2_dispatch_operator;
GRANT EXECUTE ON FUNCTION
    stateknot.record_run_archive(text,uuid,uuid,uuid,bytea,integer,jsonb),
    stateknot.record_run_archive_artifacts(text,uuid,uuid,jsonb)
TO r2_dispatch_archiver;

\connect stateknot_dispatch_qualification r2_dispatch_operator
SELECT (stateknot.put_run_retention_policy(tenant,policy_op,0,0)).revision = 1
FROM public.r2_dispatch_fixture ORDER BY tenant;
SELECT (stateknot.retire_run(tenant,run_id,retire_op,1)).recorded_by = session_user
FROM public.r2_dispatch_fixture ORDER BY tenant;

\connect stateknot_dispatch_qualification r2_dispatch_fixture_owner
-- The SQL fixture synthesizes proof inputs like the role-profile test. These
-- exercise the real recorders and never claim S3, dump, or restore evidence.
WITH sample AS (
    SELECT clock_timestamp() AT TIME ZONE 'UTC' AS observed
), times AS (
    SELECT to_char(observed,'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS observed,
           to_char(observed + interval '30 days','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS required,
           to_char(observed + interval '60 days','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS retained
    FROM sample
)
UPDATE public.r2_dispatch_fixture f SET
    archived_authority = stateknot.observe_run_archive_authority(f.tenant,f.run_id,64),
    database_proof = jsonb_build_object(
        'manifest_sha256', 'sha256:'||encode(sha256(convert_to(f.tenant||'-manifest','UTF8')),'hex'),
        'backup_evidence_sha256', 'sha256:'||encode(sha256(convert_to(f.tenant||'-evidence','UTF8')),'hex'),
        'bucket', 'stateknot-r2-archive-fixture', 'bucket_owner', f.bucket_owner,
        'key', 'retired/'||f.tenant||'/source.dump', 'version_id', 'fixture-dump+/=',
        'object_sha256','sha256:'||encode(sha256(convert_to(f.tenant||'-dump','UTF8')),'hex'),
        'byte_length', 524288,
        'kms_key_arn', 'arn:aws:kms:us-east-1:123456789012:key/12345678-1234-1234-1234-123456789012',
        'verified_at', times.observed, 'restored_at', times.observed,
        'retention_required_until', times.required, 'retain_until', times.retained)
FROM times;

UPDATE public.r2_dispatch_fixture f SET artifact_proof = jsonb_build_object(
        'manifest_sha256', f.database_proof->'manifest_sha256',
        'backup_evidence_sha256', f.database_proof->'backup_evidence_sha256',
        'inventory_sha256','sha256:'||encode(sha256(convert_to(f.tenant||'-inventory','UTF8')),'hex'),
        'bucket', 'stateknot-r2-archive-fixture', 'bucket_owner', f.bucket_owner,
        'kms_key_arn', f.database_proof->'kms_key_arn',
        'verified_at', f.database_proof->'verified_at',
        'retention_required_until', f.database_proof->'retention_required_until',
        'retain_until', CASE WHEN f.new_key IS NOT NULL THEN f.database_proof->'retain_until' END,
        'total_bytes', CASE WHEN f.new_key IS NOT NULL THEN octet_length(f.artifact_bytes) ELSE 0 END,
        'objects', COALESCE((
            SELECT jsonb_agg(jsonb_build_object(
                'artifact_id', a.artifact_id,
                'byte_length', a.content_byte_length,
                'content_sha256','sha256:'||encode(a.content_digest,'hex'),
                'registration_sha256',
                    'sha256:'||encode(stateknot.run_archive_artifact_registration_digest(a),'hex'),
                'key','retired/'||f.tenant||'/artifact.bin',
                'version_id','fixture-archive-copy+/='
            )) FROM stateknot.artifacts a WHERE (a.tenant_id,a.artifact_id)=(f.tenant,f.artifact_id)
        ),'[]'::jsonb));

\connect stateknot_dispatch_qualification r2_dispatch_archiver
SELECT (stateknot.record_run_archive(
    tenant,run_id,archive_op,retire_op,archived_authority,64,database_proof)).recorded_by = session_user
FROM public.r2_dispatch_fixture ORDER BY tenant;
SELECT (stateknot.record_run_archive_artifacts(
    tenant,run_id,archive_op,artifact_proof)).recorded_by = session_user
FROM public.r2_dispatch_fixture ORDER BY tenant;

\connect stateknot_dispatch_qualification r2_dispatch_fixture_owner
CREATE VIEW public.r2_dispatch_prerequisites AS
SELECT f.tenant,
       to_jsonb(archived) AS database_receipt,
       to_jsonb(copies) AS artifact_receipt,
       to_jsonb(old) AS retired_publication,
       to_jsonb(replacement) AS committed_publication,
       to_jsonb(a) AS registration
FROM public.r2_dispatch_fixture f
JOIN stateknot.run_archive_receipts archived
    ON (archived.tenant_id,archived.operation_id)=(f.tenant,f.archive_op)
JOIN stateknot.run_archive_artifact_receipts copies
    ON (copies.tenant_id,copies.operation_id)=(f.tenant,f.archive_op)
JOIN stateknot.artifact_publications old
    ON (old.tenant_id,old.artifact_id,old.generation)=(f.tenant,f.artifact_id,f.old_generation)
LEFT JOIN stateknot.artifact_publications replacement
    ON (replacement.tenant_id,replacement.artifact_id,replacement.generation)=
       (f.tenant,f.artifact_id,f.new_generation)
LEFT JOIN stateknot.artifacts a ON (a.tenant_id,a.artifact_id)=(f.tenant,f.artifact_id);
CREATE TABLE public.r2_dispatch_before_upgrade AS SELECT * FROM public.r2_dispatch_prerequisites;
DO $assert$
BEGIN
    IF (SELECT count(*) FROM public.r2_dispatch_before_upgrade) <> 5
       OR (SELECT count(registration) FROM public.r2_dispatch_before_upgrade) <> 5 THEN
        RAISE EXCEPTION 'schema 46 fixture did not populate real publication and archive receipts';
    END IF;
END;
$assert$;
\echo fixture=populated_schema46_prior_retirement_and_archive_receipts
