-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

\set ON_ERROR_STOP on
\set QUIET on
\pset tuples_only on
\pset format unaligned
-- Hold receipt and current policy are database facts. Pending provider evidence
-- remains an incident even after both operator transactions have committed.
DO $assert$
BEGIN
    IF NOT EXISTS (
        SELECT FROM public.r2_dispatch_fixture f
        JOIN stateknot.run_legal_holds h ON (h.tenant_id,h.run_id,h.hold_id)=(f.tenant,f.run_id,f.hold_op)
        JOIN stateknot.run_retention_policies p ON (p.tenant_id,p.operation_id)=(f.tenant,f.policy_change_op)
        WHERE f.tenant='dispatch-main' AND h.action='placed'
          AND h.recorded_by='r2_dispatch_operator' AND p.recorded_by='r2_dispatch_operator'
          AND p.revision=2 AND p.terminal_age_seconds IS NULL
    ) THEN
        RAISE EXCEPTION 'hold or emergency tenant policy was lost behind a restored request';
    END IF;
    IF EXISTS (SELECT * FROM public.r2_restored_dispatches
               EXCEPT SELECT * FROM stateknot.artifact_publication_delete_dispatches)
       OR EXISTS (SELECT * FROM stateknot.artifact_publication_delete_dispatches
                  EXCEPT SELECT * FROM public.r2_restored_dispatches) THEN
        RAISE EXCEPTION 'recording a hold or new policy altered an unresolved dispatch';
    END IF;
END;
$assert$;
\echo passed=hold_receipt_and_current_policy_preserve_unresolved_provider_incident

\connect stateknot_dispatch_qualification r2_dispatch_sender
SELECT public.r2_expect_state(
    'SELECT public.r2_send(f) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['0A000']);
SELECT public.r2_expect_state(
    'SELECT public.r2_observe_absence(f,clock_timestamp()) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['42501']);

\connect stateknot_dispatch_qualification r2_dispatch_observer
SELECT public.r2_expect_state(
    'SELECT public.r2_observe_absence(f,clock_timestamp(),supplied_key=>f.new_key) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['23505']);
SELECT public.r2_expect_state(
    'SELECT public.r2_observe_absence(f,clock_timestamp(),supplied_version=>f.replacement_version) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['23505']);
SELECT public.r2_expect_state(
    'SELECT public.r2_observe_absence(f,clock_timestamp(),supplied_bucket=>''wrong-bucket'') FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['23505']);
SELECT public.r2_expect_state(
    'SELECT public.r2_observe_absence(f,''2024-01-01 00:00:00+00'') FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['22023']);

DO $assert$
DECLARE
    current_fixture public.r2_dispatch_fixture;
    witnessed_at timestamptz;
    confirmed jsonb;
BEGIN
    SELECT * INTO STRICT current_fixture FROM public.r2_dispatch_fixture WHERE tenant='dispatch-main';
    witnessed_at := clock_timestamp();
    confirmed := public.r2_observe_absence(current_fixture,witnessed_at);
    IF confirmed IS NULL
       OR confirmed IS DISTINCT FROM public.r2_observe_absence(current_fixture,witnessed_at) THEN
        RAISE EXCEPTION 'independent exact absence was not idempotent';
    END IF;
END;
$assert$;

\connect stateknot_dispatch_qualification r2_dispatch_sender
SELECT public.r2_expect_state(
    'SELECT public.r2_send(f) FROM public.r2_dispatch_fixture f WHERE tenant=''dispatch-main''',
    ARRAY['0A000']);
\echo passed=independent_exact_absence_observation_on_restored_dispatch

\connect stateknot_dispatch_qualification r2_dispatch_observer
DO $assert$
DECLARE
    ordered_ops uuid[];
    same_source public.r2_dispatch_fixture;
    other_operation uuid;
    first_page stateknot.artifact_publication_delete_dispatches;
BEGIN
    SELECT * INTO STRICT same_source FROM public.r2_dispatch_fixture
        WHERE tenant='dispatch-cold' AND second_legacy_op IS NOT NULL;
    SELECT deletion_op INTO STRICT other_operation FROM public.r2_dispatch_fixture
        WHERE tenant='dispatch-cold' AND second_legacy_op IS NULL;
    SELECT array_agg(operation_id ORDER BY ordinality) INTO ordered_ops
        FROM stateknot.list_pending_artifact_publication_deletes('dispatch-cold',NULL,64) WITH ORDINALITY;
    -- The later Run has the earliest two operation IDs and a single source version.
    IF ordered_ops IS DISTINCT FROM ARRAY[same_source.deletion_op,same_source.second_legacy_op,other_operation] THEN
        RAISE EXCEPTION 'cold start lost an operation or returned Run order';
    END IF;
    SELECT * INTO STRICT first_page
        FROM stateknot.list_pending_artifact_publication_deletes('dispatch-cold',NULL,1);
    IF (first_page.operation_id,first_page.run_id,first_page.object_key,first_page.version_id)
       IS DISTINCT FROM (same_source.deletion_op,same_source.run_id,same_source.old_key,same_source.old_version)
       OR EXISTS (SELECT FROM stateknot.list_pending_artifact_publication_deletes('dispatch-main',NULL,64)) THEN
        RAISE EXCEPTION 'first page has wrong limit, order, tenant or source';
    END IF;
    PERFORM public.r2_observe_absence(same_source,clock_timestamp());
END;
$assert$;

\connect stateknot_dispatch_qualification r2_dispatch_observer
DO $assert$
DECLARE
    same_source public.r2_dispatch_fixture;
    other_operation uuid;
    after_settled stateknot.artifact_publication_delete_dispatches;
    after_sibling uuid;
    restarted uuid[];
BEGIN
    SELECT * INTO STRICT same_source FROM public.r2_dispatch_fixture
        WHERE tenant='dispatch-cold' AND second_legacy_op IS NOT NULL;
    SELECT deletion_op INTO STRICT other_operation FROM public.r2_dispatch_fixture
        WHERE tenant='dispatch-cold' AND second_legacy_op IS NULL;
    SELECT * INTO STRICT after_settled
        FROM stateknot.list_pending_artifact_publication_deletes('dispatch-cold',same_source.deletion_op,1);
    SELECT operation_id INTO STRICT after_sibling
        FROM stateknot.list_pending_artifact_publication_deletes('dispatch-cold',after_settled.operation_id,1);
    SELECT array_agg(operation_id ORDER BY ordinality) INTO restarted
        FROM stateknot.list_pending_artifact_publication_deletes('dispatch-cold',NULL,64) WITH ORDINALITY;
    IF (after_settled.operation_id,after_settled.run_id,after_settled.object_key,after_settled.version_id)
       IS DISTINCT FROM (same_source.second_legacy_op,same_source.run_id,same_source.old_key,same_source.old_version)
       OR after_sibling IS DISTINCT FROM other_operation
       OR restarted IS DISTINCT FROM ARRAY[same_source.second_legacy_op,other_operation]
       OR EXISTS (SELECT FROM stateknot.list_pending_artifact_publication_deletes('dispatch-cold',other_operation,64)) THEN
        RAISE EXCEPTION 'settled operation cursor or independent same-version sibling recovery differs';
    END IF;
END;
$assert$;
SELECT public.r2_expect_state(
    'SELECT * FROM stateknot.list_pending_artifact_publication_deletes(''..'',NULL,1)', ARRAY['22023']);
SELECT public.r2_expect_state(
    'SELECT * FROM stateknot.list_pending_artifact_publication_deletes(''dispatch-cold'',''00000000-0000-0000-0000-000000000000'',1)', ARRAY['22023']);
SELECT public.r2_expect_state(
    'SELECT * FROM stateknot.list_pending_artifact_publication_deletes(''dispatch-cold'',NULL,0)', ARRAY['22023']);
SELECT public.r2_expect_state(
    'SELECT * FROM stateknot.list_pending_artifact_publication_deletes(''dispatch-cold'',NULL,65)', ARRAY['22023']);
SELECT public.r2_expect_state(
    'SELECT * FROM stateknot.list_pending_artifact_publication_deletes(''dispatch-cold'',NULL,NULL)', ARRAY['22023']);
\echo passed=cold_start_same_run_same_version_operation_pagination_after_settlement
