-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

\set ON_ERROR_STOP on
\set QUIET on
\pset tuples_only on
\pset format unaligned
SET client_min_messages = warning;

DO $assert$
BEGIN
    IF EXISTS (SELECT * FROM public.r2_dispatch_before_upgrade
               EXCEPT SELECT * FROM public.r2_dispatch_prerequisites)
       OR EXISTS (SELECT * FROM public.r2_dispatch_prerequisites
                  EXCEPT SELECT * FROM public.r2_dispatch_before_upgrade) THEN
        RAISE EXCEPTION 'schema 47 changed prior receipt, publication, or registration rows';
    END IF;
    IF has_function_privilege('r2_dispatch_unprivileged',
        'stateknot.authorize_artifact_publication_delete(text,uuid,uuid,uuid,uuid,bigint,text,text,text,text,text,bigint,bytea)', 'EXECUTE')
       OR has_function_privilege('r2_dispatch_unprivileged',
        'stateknot.record_artifact_publication_absence(text,uuid,text,text,text,text,text,text,timestamptz)', 'EXECUTE')
       OR has_function_privilege('r2_dispatch_unprivileged',
        'stateknot.get_artifact_publication_delete(text,uuid)', 'EXECUTE')
       OR has_function_privilege('r2_dispatch_unprivileged',
        'stateknot.list_pending_artifact_publication_deletes(text,uuid,integer)', 'EXECUTE') THEN
        RAISE EXCEPTION 'schema 47 exposed a private routine to PUBLIC';
    END IF;
END;
$assert$;

CREATE FUNCTION public.r2_expect_state(command text, expected text[])
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog
AS $function$
BEGIN
    BEGIN
        EXECUTE command;
    EXCEPTION WHEN OTHERS THEN
        IF SQLSTATE = ANY (expected) THEN
            RETURN;
        END IF;
        RAISE;
    END;
    RAISE EXCEPTION 'unexpected success, expected SQLSTATE % for %', expected, command;
END;
$function$;

CREATE FUNCTION public.r2_send(fixture public.r2_dispatch_fixture)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path = pg_catalog
AS $function$
SELECT to_jsonb(result)
FROM stateknot.authorize_artifact_publication_delete(
    fixture.tenant, fixture.artifact_id, fixture.old_generation, fixture.deletion_op, fixture.archive_op,
    1::bigint, fixture.namespace, fixture.bucket, fixture.region, fixture.bucket_owner,
    fixture.old_version, octet_length(fixture.artifact_bytes)::bigint, sha256(fixture.artifact_bytes)) result
$function$;

CREATE FUNCTION public.r2_observe_absence(
    fixture public.r2_dispatch_fixture,
    observed_at timestamptz,
    supplied_key text DEFAULT NULL,
    supplied_version text DEFAULT NULL,
    supplied_bucket text DEFAULT NULL)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path = pg_catalog
AS $function$
SELECT to_jsonb(result)
FROM stateknot.record_artifact_publication_absence(
    fixture.tenant,fixture.deletion_op,fixture.namespace,coalesce(supplied_bucket,fixture.bucket),
    fixture.region,fixture.bucket_owner,coalesce(supplied_key,fixture.old_key),
    coalesce(supplied_version,fixture.old_version),observed_at) result
$function$;

GRANT EXECUTE ON FUNCTION
    stateknot.authorize_artifact_publication_delete(text,uuid,uuid,uuid,uuid,bigint,text,text,text,text,text,bigint,bytea),
    stateknot.get_artifact_publication_delete(text,uuid)
TO r2_dispatch_sender;
GRANT EXECUTE ON FUNCTION
    stateknot.record_artifact_publication_absence(text,uuid,text,text,text,text,text,text,timestamptz),
    stateknot.get_artifact_publication_delete(text,uuid),
    stateknot.list_pending_artifact_publication_deletes(text,uuid,integer)
TO r2_dispatch_observer;
-- Give the sender entry to the reconciler routine specifically to demonstrate
-- the actor check, beyond the normally separate production EXECUTE grants.
GRANT EXECUTE ON FUNCTION
    stateknot.record_artifact_publication_absence(text,uuid,text,text,text,text,text,text,timestamptz)
TO r2_dispatch_sender;

\connect stateknot_dispatch_qualification r2_dispatch_unprivileged
SELECT public.r2_expect_state(
    'SELECT public.r2_send(f) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['42501']);
SELECT public.r2_expect_state(
    'SELECT * FROM stateknot.get_artifact_publication_delete(''dispatch-main'', ''018c0000-0000-7000-8000-000000010009'')',
    ARRAY['42501']);
SELECT public.r2_expect_state(
    'SELECT public.r2_observe_absence(f,clock_timestamp()) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['42501']);

\connect stateknot_dispatch_qualification r2_dispatch_sender
-- The LOGIN has explicit test-only EXECUTE, complete prior archive receipts,
-- matching bytes and a concrete old data version.
SELECT public.r2_expect_state(
    'SELECT public.r2_send(f) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-fresh''',
    ARRAY['0A000']);

\connect stateknot_dispatch_qualification r2_dispatch_fixture_owner
DO $assert$
BEGIN
    IF EXISTS (SELECT FROM stateknot.artifact_publication_delete_dispatches) THEN
        RAISE EXCEPTION 'a rejected new dispatch created an operation';
    END IF;
END;
$assert$;

-- Simulate a migration owner restoring outstanding administrative evidence.
-- Only the fixture owner inserts these rows. No public API issued these requests.
INSERT INTO stateknot.artifact_publication_delete_dispatches (
    tenant_id, operation_id, artifact_id, generation, run_id, archive_operation_id,
    policy_revision, storage_namespace, bucket, region, bucket_owner, object_key,
    version_id, verified_length, verified_digest, retention_required_until,
    dispatched_at, dispatched_by)
SELECT tenant, op.id, artifact_id, old_generation, run_id, archive_op,
       1, namespace, bucket, region, bucket_owner, old_key,
       old_version, octet_length(artifact_bytes), sha256(artifact_bytes),
       (database_proof->>'retention_required_until')::timestamptz, clock_timestamp(),
       'r2_dispatch_sender'
FROM public.r2_dispatch_fixture f
CROSS JOIN LATERAL (VALUES (f.deletion_op), (f.second_legacy_op)) op(id)
WHERE tenant <> 'dispatch-fresh' AND op.id IS NOT NULL ORDER BY op.id DESC;
CREATE TABLE public.r2_restored_dispatches AS
    SELECT * FROM stateknot.artifact_publication_delete_dispatches;

\connect stateknot_dispatch_qualification r2_dispatch_sender
SELECT public.r2_expect_state(
    'SELECT public.r2_send(f) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['0A000']);
\echo passed=schema46_upgrade_public_deny_and_no_new_or_retried_dispatch
