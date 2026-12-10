-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0
-- Schema-47 trusted-server ACL profiles. Apply and audit use the same grants.
-- Execute in one transaction with search_path=pg_catalog (see .psql wrapper).
DO $profile$
DECLARE
    runtime_name text := current_setting('stateknot.profile_runtime');
    retention_name text := current_setting('stateknot.profile_retention');
    operator_name text := nullif(current_setting('stateknot.profile_operator',true),'');
    archive_writer_name text := nullif(current_setting('stateknot.profile_archive_writer',true),'');
    artifact_sweep_name text := nullif(current_setting('stateknot.profile_artifact_sweep',true),'');
    artifact_reconcile_name text := nullif(current_setting('stateknot.profile_artifact_reconcile',true),'');
    profile_target text := coalesce(
        nullif(current_setting('stateknot.profile_target',true),''),
        CASE WHEN artifact_reconcile_name IS NOT NULL THEN 'artifact_reconcile'
             WHEN artifact_sweep_name IS NOT NULL THEN 'artifact_sweep'
             WHEN archive_writer_name IS NOT NULL THEN 'archive_writer'
             WHEN operator_name IS NOT NULL THEN 'operator'
             ELSE 'base' END
    );
    apply_changes boolean := current_setting('stateknot.profile_apply')::boolean;
    owner_id oid := (SELECT oid FROM pg_roles WHERE rolname=current_user);
    runtime_id oid;
    retention_id oid;
    operator_id oid;
    archive_writer_id oid;
    artifact_sweep_id oid;
    artifact_reconcile_id oid;
    -- Operator reads expose policy and lifecycle receipts without access to Run payloads.
    operator_tables constant text[] := ARRAY['run_legal_holds','run_retention_policies','run_retirements'];
    operator_routines constant oid[] := ARRAY[
        to_regprocedure('stateknot.put_run_retention_policy(text,uuid,bigint,integer)')::oid,
        to_regprocedure('stateknot.place_run_legal_hold(text,uuid,uuid)')::oid,
        to_regprocedure('stateknot.release_run_legal_hold(text,uuid,uuid,uuid)')::oid,
        to_regprocedure('stateknot.retire_run(text,uuid,uuid,bigint)')::oid
    ];
    archive_record_routine constant oid := to_regprocedure(
        'stateknot.record_run_archive(text,uuid,uuid,uuid,bytea,integer,jsonb)'
    )::oid;
    archive_read_routine constant oid := to_regprocedure('stateknot.get_run_archive_receipt(text,uuid)')::oid;
    artifact_archive_record constant oid := to_regprocedure(
        'stateknot.record_run_archive_artifacts(text,uuid,uuid,jsonb)'
    )::oid;
    artifact_archive_read constant oid := to_regprocedure(
        'stateknot.get_run_archive_artifact_receipt(text,uuid)'
    )::oid;
    artifact_archive_guard constant oid := to_regprocedure('stateknot.guard_artifact_archive_lineage_write()')::oid;
    artifact_archive_objects constant oid := to_regprocedure(
        'stateknot.validate_run_archive_artifact_objects(text,uuid,jsonb)'
    )::oid;
    artifact_archive_registration_digest constant oid := to_regprocedure(
        'stateknot.run_archive_artifact_registration_digest(stateknot.artifacts)'
    )::oid;
    archive_writer_routines constant oid[] := ARRAY[
        archive_record_routine,archive_read_routine,artifact_archive_record,artifact_archive_read
    ];
    artifact_sweep_retire constant oid := to_regprocedure(
        'stateknot.retire_expired_artifact_publications(text,text,integer)'
    )::oid;
    artifact_sweep_list constant oid := to_regprocedure(
        'stateknot.list_retired_artifact_publications(text,text,timestamptz,uuid,uuid,integer)'
    )::oid;
    artifact_sweep_validate constant oid := to_regprocedure(
        'stateknot.validate_artifact_publication_sweep_scope(text,text,integer)'
    )::oid;
    artifact_sweep_routines constant oid[] := ARRAY[artifact_sweep_retire,artifact_sweep_list];
    artifact_dispatch_authorize constant oid := to_regprocedure('stateknot.authorize_artifact_publication_delete(text,uuid,uuid,uuid,uuid,bigint,text,text,text,text,text,bigint,bytea)')::oid;
    artifact_dispatch_read constant oid := to_regprocedure('stateknot.get_artifact_publication_delete(text,uuid)')::oid;
    artifact_dispatch_list constant oid := to_regprocedure('stateknot.list_pending_artifact_publication_deletes(text,uuid,integer)')::oid;
    artifact_dispatch_absence constant oid := to_regprocedure('stateknot.record_artifact_publication_absence(text,uuid,text,text,text,text,text,text,timestamptz)')::oid;
    artifact_dispatch_settlement constant oid := to_regprocedure('stateknot.guard_artifact_publication_delete_settlement()')::oid;
    retention_identity_guard constant oid := to_regprocedure('stateknot.require_new_run_retention_operation(text,uuid)')::oid;
    artifact_reconcile_routines constant oid[] := ARRAY[artifact_dispatch_read,artifact_dispatch_list,artifact_dispatch_absence];
    artifact_dispatch_routines constant oid[] := array_prepend(artifact_dispatch_authorize,artifact_reconcile_routines);
    artifact_ledgers constant text[] := ARRAY[
        'artifact_publications','artifact_reference_owners','artifact_reference_pins','run_archive_artifact_receipts',
        'artifact_publication_delete_dispatches'
    ];
    protected_tables constant text[] := artifact_ledgers || ARRAY['run_archive_receipts'];
    visibility_routine constant oid := to_regprocedure('stateknot.run_is_retired(text,uuid)')::oid;
    publication_reserve constant oid := to_regprocedure(
        'stateknot.reserve_artifact_publication(text,uuid,uuid,uuid,bytea,bytea,text,uuid)'
    )::oid;
    publication_guard constant oid := to_regprocedure('stateknot.guard_artifact_publication_insert()')::oid;
    publication_commit constant oid := to_regprocedure('stateknot.commit_artifact_publication_insert()')::oid;
    publication_lock constant oid := to_regprocedure('stateknot.lock_artifact_publication_tenant(text)')::oid;
    publication_definers constant oid[] := ARRAY[publication_reserve,publication_guard,publication_commit];
    reference_recorder constant oid := to_regprocedure(
        'stateknot.record_artifact_references(text,uuid,text,uuid,text,bytea,text[],uuid[],bytea[])'
    )::oid;
    tables text[] := ARRAY[
        'agent_admissions', 'agent_submission_keys', 'artifact_parents',
        'artifact_publication_delete_dispatches', 'artifact_publications',
        'artifact_reference_owners', 'artifact_reference_pins', 'artifacts',
        'child_run_budget_accounts', 'child_run_cancellation_receipts', 'child_run_cancellations',
        'child_run_join_bindings', 'child_run_join_consumptions', 'child_run_joins',
        'child_run_ownership', 'child_run_settlements', 'child_run_terminals',
        'graph_definitions', 'graph_frame_barriers', 'graph_frame_caller_bindings', 'graph_frame_closed_callers', 'graph_frame_closures', 'graph_frame_entries', 'graph_frame_heads', 'graph_frame_returns', 'graph_frame_stacks', 'graph_wait_conditions',
        'interrupt_resolutions', 'model_invocation_revisions',
        'model_invocations', 'node_attempt_completions', 'node_attempts',
        'outbox_attempt_completions', 'outbox_attempts', 'outbox_deliveries',
        'outbox_destinations', 'pending_node_result_consumptions',
        'pending_node_result_model_bindings', 'pending_node_result_tool_bindings',
        'pending_node_results', 'root_graph_barriers', 'run_archive_artifact_receipts', 'run_archive_receipts', 'run_attempt_claims', 'run_checkpoints',
        'run_events', 'run_failure_closes', 'run_legal_holds', 'run_quarantines', 'run_retention_policies',
        'run_retirements', 'run_wait_registrations', 'runs',
        'scheduler_fairness_reservations', 'scheduler_fairness_shards',
        'skill_acting_window_revocations', 'skill_acting_windows', 'skill_activation_approvals',
        'timer_firings',
        'tool_authorization_receipts', 'tool_invocation_revisions', 'tool_invocations',
        'wait_abandonments'
    ];
    updates jsonb := '{
      "runs": ["lifecycle_bytes","lifecycle_revision","lifecycle_status","changed_at",
        "journal_sequence","journal_event_id","journal_recorded_at","journal_digest",
        "fencing_epoch","lease_attempt_id","lease_acquired_at","lease_renewed_at",
        "lease_expires_at","quarantined_at","quarantine_reason","updated_at",
        "checkpoint_id","checkpoint_digest","checkpoint_superstep",
        "scheduler_ready_at","scheduler_not_before","wait_set_digest","unresolved_wait_count",
        "next_timer_due_at","next_interrupt_expiry_at","child_runtime_version","agent_deadline_at"],
      "graph_frame_heads": ["checkpoint_id","superstep","checkpoint_digest","frame_checkpoint_digest"],
      "graph_frame_stacks": ["lifetime_starts","active_namespace","active_frame_identity_digest"],
      "tool_invocations": ["current_revision","current_status","current_attempt_id","current_record_digest","updated_at"],
      "model_invocations": ["current_revision","current_status","current_attempt_id","current_record_digest","updated_at"],
      "outbox_deliveries": ["status","attempt_count","current_attempt_id","current_epoch",
        "current_attempt_started_at","current_attempt_expires_at","next_attempt_at",
        "last_completion_digest","terminal_at","updated_at"],
      "run_wait_registrations": ["status","terminal_sequence","terminal_event_id",
        "terminal_recorded_at","terminal_event_digest","resolution_digest","firing_digest",
        "abandonment_digest","updated_at"],
      "scheduler_fairness_shards": ["next_slot","next_sequence","updated_at"],
      "child_run_budget_accounts": ["account_digest","account_bytes","journal_sequence",
        "journal_event_id","journal_recorded_at","journal_digest"],
      "child_run_ownership": ["settled","terminal_pending_at"],
      "child_run_cancellations": ["delivered_at"],
      "child_run_joins": ["ready_at","consumed_at"],
      "run_failure_closes": ["completed_at"]
    }';
    principal record;
    relation record;
    col record;
    routine record;
    table_name text;
    column_name text;
    privilege text;
    allowed boolean;
    is_runtime boolean;
    is_operator boolean;
    is_archive_writer boolean;
    is_artifact_sweep boolean;
    is_artifact_reconcile boolean;
    is_restricted boolean;
    restricted_name text;
    restricted_id oid;
    restricted_routines oid[];
    column_list text;
    actual_tables text[];
BEGIN
    IF runtime_name = retention_name OR runtime_name = current_user OR retention_name = current_user
       OR runtime_name = 'public' OR retention_name = 'public' THEN
        RAISE EXCEPTION 'profile requires three distinct dedicated roles';
    END IF;
    IF (SELECT count(*) FROM pg_roles WHERE rolname IN (runtime_name,retention_name)) <> 2 THEN
        RAISE EXCEPTION 'profile principals must already exist';
    END IF;
    IF operator_name IS NULL AND current_setting('stateknot.profile_operator_required',true)='true' THEN
        RAISE EXCEPTION 'retention operator name is required';
    END IF;
    IF operator_name IS NOT NULL THEN
        IF operator_name IN (runtime_name,retention_name,current_user,'public') THEN
            RAISE EXCEPTION 'retention operator requires a distinct dedicated role';
        END IF;
        SELECT oid INTO STRICT operator_id FROM pg_roles WHERE rolname=operator_name;
    END IF;
    IF archive_writer_name IS NULL AND current_setting('stateknot.profile_archive_writer_required',true)='true' THEN
        RAISE EXCEPTION 'archive writer name is required';
    END IF;
    IF archive_writer_name IS NOT NULL THEN
        IF archive_writer_name IN (runtime_name,retention_name,current_user,'public')
           OR archive_writer_name IS NOT DISTINCT FROM operator_name THEN
            RAISE EXCEPTION 'archive writer requires a distinct dedicated role';
        END IF;
        SELECT oid INTO STRICT archive_writer_id FROM pg_roles WHERE rolname=archive_writer_name;
    END IF;
    IF artifact_sweep_name IS NULL AND current_setting('stateknot.profile_artifact_sweep_required',true)='true' THEN
        RAISE EXCEPTION 'Artifact sweep role name is required';
    END IF;
    IF artifact_sweep_name IS NOT NULL THEN
        IF artifact_sweep_name IN (runtime_name,retention_name,current_user,'public')
           OR artifact_sweep_name IS NOT DISTINCT FROM operator_name
           OR artifact_sweep_name IS NOT DISTINCT FROM archive_writer_name THEN
            RAISE EXCEPTION 'Artifact sweep requires a distinct dedicated role';
        END IF;
        SELECT oid INTO STRICT artifact_sweep_id FROM pg_roles WHERE rolname=artifact_sweep_name;
    END IF;
    IF artifact_reconcile_name IS NOT NULL THEN
        IF artifact_reconcile_name IN (runtime_name,retention_name,current_user,'public',operator_name,archive_writer_name,artifact_sweep_name) THEN
            RAISE EXCEPTION 'Artifact reconciliation requires a distinct dedicated role';
        END IF;
        SELECT oid INTO STRICT artifact_reconcile_id FROM pg_roles WHERE rolname=artifact_reconcile_name;
    END IF;
    IF profile_target NOT IN ('base','operator','archive_writer','artifact_sweep','artifact_reconcile')
       OR (profile_target='artifact_reconcile' AND artifact_reconcile_id IS NULL)
       OR (profile_target='operator' AND operator_id IS NULL)
       OR (profile_target='archive_writer' AND archive_writer_id IS NULL)
       OR (profile_target='artifact_sweep' AND artifact_sweep_id IS NULL) THEN
        RAISE EXCEPTION 'profile target must identify a configured profile';
    END IF;
    SELECT oid INTO runtime_id FROM pg_roles WHERE rolname=runtime_name;
    SELECT oid INTO retention_id FROM pg_roles WHERE rolname=retention_name;
    IF EXISTS (SELECT FROM pg_roles WHERE oid=owner_id AND (rolsuper OR rolcreaterole OR rolreplication OR rolbypassrls))
       OR (SELECT datdba FROM pg_database WHERE datname=current_database()) <> owner_id
       OR (SELECT nspowner FROM pg_namespace WHERE nspname='stateknot') IS DISTINCT FROM owner_id
       OR (SELECT relowner FROM pg_class WHERE oid='public._sqlx_migrations'::regclass) <> owner_id THEN
        RAISE EXCEPTION 'run as the non-superuser dedicated database and migration owner';
    END IF;
    FOR principal IN
        SELECT * FROM pg_roles WHERE rolname IN (runtime_name,retention_name,operator_name,archive_writer_name,artifact_sweep_name,artifact_reconcile_name)
    LOOP
        IF principal.rolsuper OR principal.rolcreatedb OR principal.rolcreaterole
           OR principal.rolreplication OR principal.rolbypassrls OR NOT principal.rolcanlogin
           OR (principal.oid IN (operator_id,archive_writer_id,artifact_sweep_id,artifact_reconcile_id) AND principal.rolinherit)
           OR EXISTS (SELECT FROM pg_auth_members WHERE member=principal.oid)
           OR EXISTS (SELECT FROM pg_auth_members WHERE roleid=principal.oid)
           OR EXISTS (SELECT FROM pg_database WHERE datdba=principal.oid) THEN
            RAISE EXCEPTION 'profile principals must be unprivileged standalone login roles';
        END IF;
    END LOOP;
    IF (SELECT array_agg(version ORDER BY version) FROM public._sqlx_migrations WHERE success)
       IS DISTINCT FROM ARRAY(SELECT generate_series(1,47)::bigint)
       OR (SELECT count(*) FROM public._sqlx_migrations) <> 47 THEN
        RAISE EXCEPTION 'profile requires exact schema version 47';
    END IF;
    SELECT array_agg(relname::text ORDER BY relname COLLATE "C") INTO actual_tables
      FROM pg_class WHERE relnamespace='stateknot'::regnamespace AND relkind IN ('r','p','v','m','f','S');
    IF actual_tables IS DISTINCT FROM tables THEN
        RAISE EXCEPTION 'profile table inventory does not match schema 47';
    END IF;
    IF array_position(operator_routines,NULL::oid) IS NOT NULL
       OR EXISTS (
           SELECT FROM pg_proc WHERE oid=ANY(operator_routines)
             AND (prokind<>'f' OR NOT prosecdef OR proconfig IS DISTINCT FROM ARRAY['search_path=pg_catalog'])
       ) THEN
        RAISE EXCEPTION 'profile requires the exact schema-40 retention operator functions';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_class WHERE oid=to_regclass('stateknot.run_archive_receipts') AND relkind='r'
    ) OR (SELECT count(*) FROM pg_proc WHERE oid IN (archive_record_routine,archive_read_routine)
          AND prokind='f' AND prosecdef AND proconfig=ARRAY['search_path=pg_catalog']
          AND prorettype='stateknot.run_archive_receipts'::regtype
          AND proretset=(oid=archive_read_routine)
          AND ((oid=archive_record_routine AND provolatile='v')
               OR (oid=archive_read_routine AND provolatile='s'))) <> 2 THEN
        RAISE EXCEPTION 'profile requires the schema-42 receipt table and exact archive writer functions';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_class WHERE oid=to_regclass('stateknot.run_archive_artifact_receipts') AND relkind='r'
    ) OR (SELECT count(*) FROM pg_proc WHERE oid IN (artifact_archive_record,artifact_archive_read)
          AND prokind='f' AND prosecdef AND proconfig=ARRAY['search_path=pg_catalog']
          AND prorettype=to_regtype('stateknot.run_archive_artifact_receipts')
          AND proretset=(oid=artifact_archive_read)
          AND ((oid=artifact_archive_record AND provolatile='v')
               OR (oid=artifact_archive_read AND provolatile='s'))) <> 2
      OR NOT EXISTS (
        SELECT FROM pg_proc WHERE oid=artifact_archive_guard
          AND prokind='f' AND prosecdef AND provolatile='v' AND NOT proretset
          AND prorettype='trigger'::regtype AND proconfig=ARRAY['search_path=pg_catalog']
    ) OR NOT EXISTS (
        SELECT FROM pg_trigger
        WHERE tgrelid=to_regclass('stateknot.artifact_parents')
          AND tgname='artifact_archive_lineage_before_insert' AND tgfoid=artifact_archive_guard
          AND tgtype=7 AND NOT tgisinternal AND tgenabled IN ('O','A')
          AND tgconstraint=0 AND tgqual IS NULL AND tgnargs=0
    ) OR NOT EXISTS (
        SELECT FROM pg_trigger
        WHERE tgrelid=to_regclass('stateknot.run_archive_artifact_receipts')
          AND tgname='run_archive_artifact_receipts_immutable'
          AND tgfoid=to_regprocedure('stateknot.reject_run_retention_edit()')
          -- Statement-level BEFORE UPDATE (16), DELETE (8) and TRUNCATE (32).
          AND tgtype=58 AND NOT tgisinternal AND tgenabled IN ('O','A')
          AND tgconstraint=0 AND tgqual IS NULL AND tgnargs=0
    ) OR (SELECT count(*) FROM pg_proc
          WHERE oid IN (artifact_archive_objects,artifact_archive_registration_digest)
            AND prokind='f' AND NOT prosecdef AND NOT proretset AND provolatile='s'
            AND proconfig=ARRAY['search_path=pg_catalog']
            AND ((oid=artifact_archive_objects AND prorettype='numeric'::regtype)
              OR (oid=artifact_archive_registration_digest AND prorettype='bytea'::regtype))) <> 2 THEN
        RAISE EXCEPTION 'profile requires the schema-45 Artifact archive receipt table, functions and lineage guard';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_proc WHERE oid=visibility_routine AND prokind='f'
          AND prosecdef AND provolatile='s' AND NOT proretset AND prorettype='boolean'::regtype
          AND proconfig=ARRAY['search_path=pg_catalog']
    ) THEN
        RAISE EXCEPTION 'profile requires the exact Run retirement visibility function';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_class WHERE oid=to_regclass('stateknot.artifact_publications') AND relkind='r'
    ) OR NOT EXISTS (
        SELECT FROM pg_proc WHERE oid=publication_reserve
          AND prokind='f' AND prosecdef AND provolatile='v' AND proretset
          AND prorettype='record'::regtype AND proconfig=ARRAY['search_path=pg_catalog']
          AND proallargtypes[9:10]=ARRAY['text'::regtype::oid,'boolean'::regtype::oid]
          AND proargmodes[9:10]=ARRAY['t'::"char",'t'::"char"]
          AND proargnames[9:10]=ARRAY['object_key','is_registered']
    ) OR (SELECT count(*) FROM pg_proc WHERE oid IN (publication_guard,publication_commit)
          AND prokind='f' AND prosecdef AND provolatile='v' AND NOT proretset
          AND prorettype='trigger'::regtype AND proconfig=ARRAY['search_path=pg_catalog']) <> 2
      OR NOT EXISTS (
        SELECT FROM pg_proc WHERE oid=publication_lock
          AND prokind='f' AND NOT prosecdef AND provolatile='v' AND NOT proretset
          AND prorettype='void'::regtype AND proconfig=ARRAY['search_path=pg_catalog']
    ) THEN
        RAISE EXCEPTION 'profile requires the schema-43 Artifact publication table and functions';
    END IF;
    -- pg_trigger.tgtype combines the ROW (1), BEFORE (2), and INSERT (4) flags.
    IF (SELECT count(*) FROM pg_trigger
         WHERE tgrelid=to_regclass('stateknot.artifacts')
           AND NOT tgisinternal AND tgenabled IN ('O','A')
           AND tgconstraint=0 AND tgqual IS NULL AND tgnargs=0
           AND ((tgname='artifact_publication_before_insert' AND tgfoid=publication_guard AND tgtype=7)
                OR (tgname='artifact_publication_after_insert' AND tgfoid=publication_commit AND tgtype=5))) <> 2 THEN
        RAISE EXCEPTION 'profile requires both enabled Artifact publication insert triggers';
    END IF;
    IF (SELECT count(*) FROM pg_class WHERE relkind='r' AND oid IN (
        to_regclass('stateknot.artifact_reference_owners'), to_regclass('stateknot.artifact_reference_pins')
    )) <> 2 OR NOT EXISTS (
        SELECT FROM pg_index
        WHERE indexrelid=to_regclass('stateknot.artifact_reference_pins_target')
          AND indrelid=to_regclass('stateknot.artifact_reference_pins')
          AND indisvalid AND indisready AND indislive AND indnkeyatts=2 AND indnatts=2
          AND indpred IS NULL AND indexprs IS NULL
          AND pg_get_indexdef(indexrelid,1,false)='target_tenant_id'
          AND pg_get_indexdef(indexrelid,2,false)='artifact_id'
    ) OR NOT EXISTS (
        SELECT FROM pg_proc WHERE oid=reference_recorder
          AND prokind='f' AND prosecdef AND provolatile='v' AND NOT proretset
          AND prorettype='void'::regtype AND proconfig=ARRAY['search_path=pg_catalog']
    ) THEN
        RAISE EXCEPTION 'profile requires the schema-44 Artifact reference receipt tables, target index and function';
    END IF;
    IF (SELECT count(*) FROM pg_proc
          WHERE oid=ANY(artifact_sweep_routines)
            AND prokind='f' AND prosecdef AND proretset AND NOT proisstrict
            AND pronargdefaults=0 AND provariadic=0
            AND prorettype=to_regtype('stateknot.artifact_publications')
            AND proconfig=ARRAY['search_path=pg_catalog']
            AND ((oid=artifact_sweep_retire AND provolatile='v')
                 OR (oid=artifact_sweep_list AND provolatile='s'))) <> 2
       OR NOT EXISTS (
          SELECT FROM pg_proc WHERE oid=artifact_sweep_validate
            AND prokind='f' AND NOT prosecdef AND NOT proretset AND provolatile='s'
            AND prorettype='void'::regtype AND proconfig=ARRAY['search_path=pg_catalog']
       ) OR (SELECT count(*) FROM pg_index WHERE indrelid=to_regclass('stateknot.artifact_publications')
          AND indexrelid IN (to_regclass('stateknot.artifact_publications_expiring'),
                              to_regclass('stateknot.artifact_publications_retired_scan'),
                              to_regclass('stateknot.artifact_publications_registration_history'))
          AND indisvalid AND indisready AND indislive) <> 3 THEN
        RAISE EXCEPTION 'profile requires the schema-46 Artifact sweep functions and indexes';
    END IF;
    IF NOT EXISTS (
        SELECT FROM pg_class
        WHERE oid=to_regclass('stateknot.artifact_publication_delete_dispatches') AND relkind='r'
    ) OR (SELECT count(*) FROM pg_proc
          WHERE oid=ANY(artifact_dispatch_routines) AND prokind='f'
            AND prosecdef=(oid<>artifact_dispatch_authorize)
            AND NOT proisstrict AND pronargdefaults=0 AND provariadic=0
            AND prorettype=to_regtype('stateknot.artifact_publication_delete_dispatches')
            AND proconfig=ARRAY['search_path=pg_catalog']
            AND proretset=(oid IN (artifact_dispatch_read,artifact_dispatch_list))
            AND provolatile = CASE WHEN oid IN (artifact_dispatch_read,artifact_dispatch_list)
                                   THEN 's'::"char" ELSE 'v'::"char" END) <> 4
       OR (SELECT count(*) FROM pg_proc p
           WHERE p.prokind='f' AND p.provolatile='v' AND NOT p.proretset
             AND p.proconfig=ARRAY['search_path=pg_catalog']
             AND (p.oid,p.prosecdef,p.prorettype) IN (
               (artifact_dispatch_settlement,false,'trigger'::regtype),
               (retention_identity_guard,false,'void'::regtype)
       )) <> 2
       OR (SELECT count(*) FROM pg_trigger
            WHERE NOT tgisinternal AND tgenabled IN ('O','A')
              AND tgconstraint=0 AND tgqual IS NULL AND tgnargs=0
              AND (tgrelid,tgname,tgtype,tgfoid) IN (
           (to_regclass('stateknot.artifact_publication_delete_dispatches'),'artifact_publication_delete_dispatches_immutable',
            42,to_regprocedure('stateknot.reject_run_retention_edit()')),
           (to_regclass('stateknot.artifact_publication_delete_dispatches'),'artifact_publication_delete_dispatches_settlement',
            19,artifact_dispatch_settlement)
       )) <> 2
       OR NOT EXISTS (
           SELECT FROM pg_index i
           WHERE i.indexrelid=to_regclass('stateknot.artifact_publication_delete_dispatches_pending_operation')
             AND i.indrelid=to_regclass('stateknot.artifact_publication_delete_dispatches')
             AND i.indisvalid AND i.indisready AND i.indislive AND NOT i.indisunique
             AND i.indnkeyatts=2 AND i.indnatts=2 AND i.indexprs IS NULL
             AND pg_get_indexdef(i.indexrelid,1,false)='tenant_id'
             AND pg_get_indexdef(i.indexrelid,2,false)='operation_id'
             AND pg_get_expr(i.indpred,i.indrelid)='(absence_recorded_at IS NULL)'
       )
       OR NOT (SELECT count(*)=1 AND bool_and(i.indisprimary AND i.indisvalid AND i.indisready AND i.indislive
                  AND i.indnkeyatts=2 AND i.indnatts=2 AND i.indpred IS NULL AND i.indexprs IS NULL
                  AND pg_get_indexdef(i.indexrelid,1,false)='tenant_id'
                  AND pg_get_indexdef(i.indexrelid,2,false)='operation_id')
           FROM pg_index i
           WHERE i.indrelid=to_regclass('stateknot.artifact_publication_delete_dispatches') AND i.indisunique) THEN
        RAISE EXCEPTION 'profile requires the schema-47 Artifact dispatch ledger, functions, guards and index';
    END IF;
    IF EXISTS (SELECT FROM pg_class WHERE relnamespace='stateknot'::regnamespace AND relowner<>owner_id)
       OR EXISTS (
           SELECT FROM pg_proc WHERE pronamespace='stateknot'::regnamespace
             AND (proowner<>owner_id
                  OR (prosecdef AND oid<>visibility_routine
                      AND NOT oid=ANY(operator_routines) AND NOT oid=ANY(archive_writer_routines)
                      AND NOT oid=ANY(artifact_sweep_routines) AND NOT oid=ANY(publication_definers)
                      AND NOT oid=ANY(artifact_reconcile_routines)
                      AND oid<>reference_recorder AND oid<>artifact_archive_guard))
       ) THEN
        RAISE EXCEPTION 'profile requires owner-controlled objects and only allowlisted definer functions';
    END IF;
    -- Reject misspelled or removed update columns rather than silently weakening
    -- the audit. New columns receive no UPDATE permission automatically.
    FOR table_name, column_name IN SELECT key, jsonb_array_elements_text(value) FROM jsonb_each(updates) LOOP
        IF NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid=format('stateknot.%I',table_name)::regclass
                       AND attname=column_name AND attnum>0 AND NOT attisdropped AND attgenerated='') THEN
            RAISE EXCEPTION 'unknown mutable column in role profile: %.%', table_name,column_name;
        END IF;
    END LOOP;
    IF apply_changes AND profile_target='base' THEN
        EXECUTE format('REVOKE CREATE,TEMPORARY ON DATABASE %I FROM PUBLIC',current_database());
        EXECUTE format('REVOKE ALL ON DATABASE %I FROM %I,%I',current_database(),runtime_name,retention_name);
        EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I,%I',current_database(),runtime_name,retention_name);
        EXECUTE format('REVOKE ALL ON SCHEMA public,stateknot FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('GRANT USAGE ON SCHEMA public,stateknot TO %I,%I',runtime_name,retention_name);
        EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA stateknot FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('REVOKE ALL ON TABLE public._sqlx_migrations FROM PUBLIC,%I,%I',runtime_name,retention_name);
        FOR relation IN SELECT oid FROM pg_class WHERE (relnamespace='stateknot'::regnamespace AND relkind='r')
                        OR oid='public._sqlx_migrations'::regclass LOOP
            SELECT string_agg(quote_ident(attname),',') INTO column_list FROM pg_attribute
             WHERE attrelid=relation.oid AND attnum>0 AND NOT attisdropped;
            EXECUTE format('REVOKE ALL (%s) ON TABLE %s FROM PUBLIC,%I,%I',column_list,relation.oid::regclass,runtime_name,retention_name);
        END LOOP;
        EXECUTE format('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA stateknot FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('GRANT EXECUTE ON FUNCTION stateknot.is_uuid_v7(uuid),
            stateknot.run_is_retired(text,uuid), %s, %s TO %I',
            publication_reserve::regprocedure,reference_recorder::regprocedure,runtime_name);
        EXECUTE format('GRANT SELECT ON public._sqlx_migrations TO %I,%I',runtime_name,retention_name);
        FOREACH table_name IN ARRAY tables LOOP
            IF NOT table_name=ANY(operator_tables) AND NOT table_name=ANY(protected_tables) THEN
                EXECUTE format('GRANT SELECT,INSERT ON stateknot.%I TO %I',table_name,runtime_name);
            END IF;
        END LOOP;
        FOR table_name, column_name IN SELECT key,jsonb_array_elements_text(value) FROM jsonb_each(updates) LOOP
            EXECUTE format('GRANT UPDATE (%I) ON stateknot.%I TO %I',column_name,table_name,runtime_name);
        END LOOP;
        -- PostgreSQL requires UPDATE on at least one column for FOR UPDATE SKIP
        -- LOCKED. This trusted destructive-maintenance principal is restricted
        -- to the disposable reservation ledger, never run/invocation evidence.
        EXECUTE format('GRANT SELECT,DELETE,UPDATE (reservation_id) ON stateknot.scheduler_fairness_reservations TO %I',retention_name);
        -- No automatic grants for future migrations. New objects require a
        -- reviewed profile update and reapplication before runtime rollout.
        EXECUTE format('ALTER DEFAULT PRIVILEGES REVOKE ALL ON TABLES FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA stateknot REVOKE ALL ON TABLES FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES REVOKE ALL ON FUNCTIONS FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA stateknot REVOKE ALL ON FUNCTIONS FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES REVOKE ALL ON SEQUENCES FROM PUBLIC,%I,%I',runtime_name,retention_name);
        EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA stateknot REVOKE ALL ON SEQUENCES FROM PUBLIC,%I,%I',runtime_name,retention_name);
    ELSIF apply_changes THEN
        -- Apply only the requested restricted profile. All other configured
        -- roles must already pass the audit below.
        CASE profile_target
            WHEN 'operator' THEN
                restricted_name := operator_name;
                restricted_id := operator_id;
                restricted_routines := operator_routines;
            WHEN 'archive_writer' THEN
                restricted_name := archive_writer_name;
                restricted_id := archive_writer_id;
                restricted_routines := archive_writer_routines;
            WHEN 'artifact_sweep' THEN
                restricted_name := artifact_sweep_name;
                restricted_id := artifact_sweep_id;
                restricted_routines := artifact_sweep_routines;
            WHEN 'artifact_reconcile' THEN
                restricted_name := artifact_reconcile_name;
                restricted_id := artifact_reconcile_id;
                restricted_routines := artifact_reconcile_routines;
        END CASE;
        -- Recognize a role which already holds a different restricted profile,
        -- including an archive writer provisioned before schema 45.
        IF EXISTS (
            SELECT FROM (VALUES
                ('operator',operator_routines),
                ('archive_writer',ARRAY[archive_record_routine,archive_read_routine]),
                ('artifact_sweep',artifact_sweep_routines),
                ('artifact_reconcile',artifact_reconcile_routines)
            ) profiles(name,routines)
            WHERE profiles.name<>profile_target
              AND (SELECT count(*) FROM pg_proc p WHERE p.oid=ANY(profiles.routines)
                    AND EXISTS (SELECT FROM aclexplode(p.proacl) acl
                        WHERE acl.grantee=restricted_id AND acl.privilege_type='EXECUTE'))
                  = cardinality(profiles.routines)
        ) THEN
            RAISE EXCEPTION 'restricted role already holds the other profile routine suite';
        END IF;
        EXECUTE format('REVOKE ALL ON DATABASE %I FROM %I',current_database(),restricted_name);
        EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I',current_database(),restricted_name);
        EXECUTE format('REVOKE ALL ON SCHEMA public,stateknot FROM %I',restricted_name);
        EXECUTE format('GRANT USAGE ON SCHEMA stateknot TO %I',restricted_name);
        EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA stateknot FROM %I',restricted_name);
        EXECUTE format('REVOKE ALL ON TABLE public._sqlx_migrations FROM %I',restricted_name);
        FOR relation IN SELECT oid FROM pg_class WHERE (relnamespace='stateknot'::regnamespace AND relkind='r')
                        OR oid='public._sqlx_migrations'::regclass LOOP
            SELECT string_agg(quote_ident(attname),',') INTO column_list FROM pg_attribute
             WHERE attrelid=relation.oid AND attnum>0 AND NOT attisdropped;
            EXECUTE format('REVOKE ALL (%s) ON TABLE %s FROM %I',column_list,relation.oid::regclass,restricted_name);
        END LOOP;
        IF profile_target='operator' THEN
            FOREACH table_name IN ARRAY operator_tables LOOP
                EXECUTE format('GRANT SELECT ON stateknot.%I TO %I',table_name,restricted_name);
            END LOOP;
        END IF;
        EXECUTE format('REVOKE ALL ON ALL ROUTINES IN SCHEMA stateknot FROM %I',restricted_name);
        FOR routine IN SELECT oid FROM pg_proc WHERE oid=ANY(restricted_routines) LOOP
            EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I',routine.oid::regprocedure,restricted_name);
        END LOOP;
        FOREACH privilege IN ARRAY ARRAY['TABLES','FUNCTIONS','SEQUENCES'] LOOP
            EXECUTE format('ALTER DEFAULT PRIVILEGES REVOKE ALL ON %s FROM %I',privilege,restricted_name);
            EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA stateknot REVOKE ALL ON %s FROM %I',privilege,restricted_name);
        END LOOP;
    END IF;
    -- Global defaults can be implicit (functions normally grant PUBLIC EXECUTE)
    -- or explicit; per-schema defaults add privileges rather than subtracting.
    FOREACH privilege IN ARRAY ARRAY['r','f','S'] LOOP
        IF EXISTS (
            SELECT FROM aclexplode(coalesce(
                (SELECT defaclacl FROM pg_default_acl WHERE defaclrole=owner_id
                 AND defaclnamespace=0 AND defaclobjtype=privilege::"char"),
                acldefault(privilege::"char",owner_id))) acl
            WHERE grantee=0 OR grantee IN (runtime_id,retention_id,operator_id,archive_writer_id,artifact_sweep_id,artifact_reconcile_id)
        ) OR EXISTS (
            SELECT FROM pg_default_acl d CROSS JOIN LATERAL aclexplode(d.defaclacl) acl
             WHERE defaclrole=owner_id AND defaclobjtype=privilege::"char"
               AND defaclnamespace='stateknot'::regnamespace
               AND (grantee=0 OR grantee IN (runtime_id,retention_id,operator_id,archive_writer_id,artifact_sweep_id,artifact_reconcile_id))
        ) THEN
            RAISE EXCEPTION 'unsafe default privileges for future profile objects';
        END IF;
    END LOOP;
    -- Effective privileges, not only direct ACL entries: PUBLIC grants and
    -- column grants are additive and must not bypass the allowlist.
    FOR principal IN
        SELECT oid,rolname FROM pg_roles WHERE rolname IN (runtime_name,retention_name,operator_name,archive_writer_name,artifact_sweep_name,artifact_reconcile_name)
    LOOP
        is_runtime := principal.rolname=runtime_name;
        is_operator := principal.oid IS NOT DISTINCT FROM operator_id;
        is_archive_writer := principal.oid IS NOT DISTINCT FROM archive_writer_id;
        is_artifact_sweep := principal.oid IS NOT DISTINCT FROM artifact_sweep_id;
        is_artifact_reconcile := principal.oid IS NOT DISTINCT FROM artifact_reconcile_id;
        is_restricted := is_operator OR is_archive_writer OR is_artifact_sweep OR is_artifact_reconcile;
        IF NOT has_database_privilege(principal.oid,current_database(),'CONNECT')
           OR has_database_privilege(principal.oid,current_database(),'CREATE,TEMPORARY')
           OR has_database_privilege(principal.oid,current_database(),'CONNECT WITH GRANT OPTION')
           OR has_parameter_privilege(principal.oid,'session_replication_role','SET,ALTER SYSTEM')
           OR EXISTS (SELECT FROM pg_namespace WHERE nspname !~ '^pg_' AND has_schema_privilege(principal.oid,oid,'CREATE'))
           OR NOT has_schema_privilege(principal.oid,'stateknot','USAGE')
           OR has_schema_privilege(principal.oid,'public','USAGE')
              IS DISTINCT FROM (NOT is_restricted) THEN
            RAISE EXCEPTION 'unsafe database/schema privileges for profile principal';
        END IF;
        IF has_schema_privilege(principal.oid,'public','USAGE WITH GRANT OPTION')
           OR has_schema_privilege(principal.oid,'stateknot','USAGE WITH GRANT OPTION') THEN
            RAISE EXCEPTION 'unexpected schema grant option';
        END IF;
        IF is_restricted AND EXISTS (
            SELECT FROM pg_namespace n
            WHERE n.nspname NOT IN ('stateknot','information_schema') AND n.nspname !~ '^pg_'
              AND has_schema_privilege(principal.oid,n.oid,'USAGE')
        ) THEN
            RAISE EXCEPTION 'unexpected restricted role schema usage';
        END IF;
        FOR relation IN
            SELECT c.oid,c.relname,
                   n.nspname='stateknot' AND c.relname=ANY(operator_tables) AS retention_metadata,
                   n.nspname='stateknot' AND c.relname=ANY(protected_tables) AS protected_metadata
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE (n.nspname='stateknot' AND c.relkind='r') OR c.oid='public._sqlx_migrations'::regclass
               OR (is_restricted AND n.nspname<>'information_schema' AND n.nspname !~ '^pg_'
                   AND c.relkind IN ('r','p','v','m','f'))
        LOOP
            FOREACH privilege IN ARRAY ARRAY['SELECT','INSERT','UPDATE','DELETE','TRUNCATE','REFERENCES','TRIGGER'] LOOP
                allowed := CASE
                    WHEN (is_restricted AND NOT is_operator) OR relation.protected_metadata THEN false
                    WHEN is_operator THEN relation.retention_metadata AND privilege='SELECT'
                    WHEN relation.retention_metadata THEN false
                    WHEN relation.relname='_sqlx_migrations' THEN privilege='SELECT'
                    WHEN is_runtime THEN privilege IN ('SELECT','INSERT')
                    ELSE relation.relname='scheduler_fairness_reservations' AND privilege IN ('SELECT','DELETE') END;
                IF has_table_privilege(principal.oid,relation.oid,privilege) <> allowed
                   OR has_table_privilege(principal.oid,relation.oid,privilege||' WITH GRANT OPTION') THEN
                    RAISE EXCEPTION 'table privilege mismatch: %.%',relation.relname,privilege;
                END IF;
            END LOOP;
            IF current_setting('server_version_num')::int >= 170000
               AND has_table_privilege(principal.oid,relation.oid,'MAINTAIN') THEN
                RAISE EXCEPTION 'unexpected table maintenance privilege';
            END IF;
            FOR col IN SELECT attnum,attname FROM pg_attribute WHERE attrelid=relation.oid AND attnum>0 AND NOT attisdropped LOOP
                FOREACH privilege IN ARRAY ARRAY['SELECT','INSERT','UPDATE','REFERENCES'] LOOP
                    allowed := CASE
                        WHEN (is_restricted AND NOT is_operator) OR relation.protected_metadata THEN false
                        WHEN is_operator THEN relation.retention_metadata AND privilege='SELECT'
                        WHEN relation.retention_metadata THEN false
                        WHEN relation.relname='_sqlx_migrations' THEN privilege='SELECT'
                        WHEN is_runtime THEN privilege IN ('SELECT','INSERT') OR
                            (privilege='UPDATE' AND coalesce(updates->relation.relname ? col.attname,false))
                        ELSE relation.relname='scheduler_fairness_reservations' AND
                            (privilege='SELECT' OR (privilege='UPDATE' AND col.attname='reservation_id')) END;
                    IF has_column_privilege(principal.oid,relation.oid,col.attnum,privilege) <> allowed
                       OR has_column_privilege(principal.oid,relation.oid,col.attnum,privilege||' WITH GRANT OPTION') THEN
                        RAISE EXCEPTION 'column privilege mismatch: %.%.%',relation.relname,col.attname,privilege;
                    END IF;
                END LOOP;
            END LOOP;
        END LOOP;
        IF is_restricted AND EXISTS (
            SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE CASE WHEN c.relkind='S' AND n.nspname<>'information_schema' AND n.nspname !~ '^pg_'
                       THEN has_sequence_privilege(principal.oid,c.oid,'SELECT,USAGE,UPDATE')
                       ELSE false END
        ) THEN
            RAISE EXCEPTION 'unexpected restricted role sequence access';
        END IF;
        FOR routine IN
            SELECT p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE n.nspname='stateknot'
               OR (is_restricted AND n.nspname<>'information_schema' AND n.nspname !~ '^pg_')
        LOOP
            allowed := CASE
                WHEN is_archive_writer THEN routine.oid=ANY(archive_writer_routines)
                WHEN is_artifact_sweep THEN routine.oid=ANY(artifact_sweep_routines)
                WHEN is_artifact_reconcile THEN routine.oid=ANY(artifact_reconcile_routines)
                WHEN is_operator THEN routine.oid=ANY(operator_routines)
                ELSE is_runtime AND routine.oid IN ('stateknot.is_uuid_v7(uuid)'::regprocedure::oid,
                                                    visibility_routine,publication_reserve,reference_recorder)
            END;
            IF has_function_privilege(principal.oid,routine.oid,'EXECUTE') <> allowed
               OR has_function_privilege(principal.oid,routine.oid,'EXECUTE WITH GRANT OPTION') THEN
                RAISE EXCEPTION 'function privilege mismatch';
            END IF;
        END LOOP;
    END LOOP;
    -- Independent backup readers may have explicit SELECT without grant option on
    -- publication and receipt ledgers. Dispatch authority is owner-only.
    IF EXISTS (
        SELECT FROM pg_class c CROSS JOIN LATERAL aclexplode(c.relacl) acl
        WHERE c.relnamespace='stateknot'::regnamespace AND c.relname=ANY(artifact_ledgers)
          AND acl.grantee<>owner_id
          AND (acl.grantee=0 OR acl.privilege_type<>'SELECT' OR acl.is_grantable)
    ) OR EXISTS (
        SELECT FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
        CROSS JOIN LATERAL aclexplode(a.attacl) acl
        WHERE c.relnamespace='stateknot'::regnamespace AND c.relname=ANY(artifact_ledgers)
          AND acl.grantee<>owner_id
          AND (c.relname='artifact_publication_delete_dispatches' OR acl.grantee=0
               OR acl.privilege_type<>'SELECT' OR acl.is_grantable)
    ) OR EXISTS (
        SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',owner_id))) acl
        WHERE p.oid IN (publication_reserve,publication_guard,publication_commit,publication_lock,
                        reference_recorder,artifact_archive_guard,artifact_archive_objects,
                        artifact_archive_registration_digest,artifact_sweep_validate)
          AND acl.grantee<>owner_id
          AND NOT (p.oid IN (publication_reserve,reference_recorder) AND acl.grantee=runtime_id
                   AND NOT acl.is_grantable)
    ) OR EXISTS (
        SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',owner_id))) acl
        WHERE (p.oid=ANY(artifact_dispatch_routines)
               OR p.oid IN (artifact_dispatch_settlement,retention_identity_guard))
          AND acl.grantee<>owner_id
          AND (NOT p.oid=ANY(artifact_reconcile_routines)
               OR acl.grantee IS DISTINCT FROM artifact_reconcile_id OR acl.is_grantable)
    ) OR EXISTS (
        SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',owner_id))) acl
        WHERE p.oid IN (artifact_archive_record,artifact_archive_read)
          AND acl.grantee<>owner_id
          AND (acl.grantee=0 OR acl.is_grantable
               OR (archive_writer_id IS NOT NULL AND acl.grantee<>archive_writer_id))
    ) OR EXISTS (
        SELECT FROM pg_proc p CROSS JOIN LATERAL aclexplode(coalesce(p.proacl,acldefault('f',owner_id))) acl
        WHERE p.oid=ANY(artifact_sweep_routines)
          AND acl.grantee<>owner_id
          AND (acl.grantee IS DISTINCT FROM artifact_sweep_id OR acl.is_grantable)
    ) THEN
        RAISE EXCEPTION 'unexpected direct privilege on the Artifact publication or receipt boundary';
    END IF;
END
$profile$;
