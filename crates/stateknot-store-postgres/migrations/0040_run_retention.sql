-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE stateknot.run_retention_policies (
    tenant_id text NOT NULL CHECK (
        octet_length(tenant_id) BETWEEN 1 AND 128
        AND tenant_id ~ '^[A-Za-z0-9._:-]+$'
        AND tenant_id NOT IN ('.', '..')
    ),
    revision bigint NOT NULL CHECK (revision > 0),
    operation_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(operation_id)),
    terminal_age_seconds integer CHECK (terminal_age_seconds >= 0),
    recorded_at timestamptz(6) NOT NULL CHECK (isfinite(recorded_at)),
    recorded_by text NOT NULL,
    PRIMARY KEY (tenant_id, revision),
    UNIQUE (tenant_id, operation_id)
);

CREATE TABLE stateknot.run_legal_holds (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    hold_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(hold_id)),
    action text NOT NULL,
    operation_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(operation_id)),
    recorded_at timestamptz(6) NOT NULL CHECK (isfinite(recorded_at)),
    recorded_by text NOT NULL,
    PRIMARY KEY (tenant_id, run_id, hold_id, action),
    UNIQUE (tenant_id, operation_id),
    FOREIGN KEY (tenant_id, run_id)
        REFERENCES stateknot.runs (tenant_id, run_id) ON DELETE RESTRICT,
    CHECK (
        (action = 'placed' AND operation_id = hold_id)
        OR (action = 'released' AND operation_id <> hold_id)
    )
);

CREATE TABLE stateknot.run_retirements (
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    operation_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(operation_id)),
    policy_revision bigint NOT NULL,
    terminal_at timestamptz(6) NOT NULL CHECK (isfinite(terminal_at)),
    terminal_lifecycle_revision numeric(20, 0) NOT NULL
        CHECK (terminal_lifecycle_revision BETWEEN 1 AND 18446744073709551615),
    journal_sequence bigint NOT NULL,
    journal_event_id uuid NOT NULL CHECK (stateknot.is_uuid_v7(journal_event_id)),
    journal_recorded_at timestamptz(6) NOT NULL CHECK (isfinite(journal_recorded_at)),
    journal_digest bytea NOT NULL CHECK (octet_length(journal_digest) = 32),
    recorded_at timestamptz(6) NOT NULL CHECK (isfinite(recorded_at)),
    recorded_by text NOT NULL,
    PRIMARY KEY (tenant_id, run_id),
    UNIQUE (tenant_id, operation_id),
    FOREIGN KEY (tenant_id, run_id)
        REFERENCES stateknot.runs (tenant_id, run_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, policy_revision)
        REFERENCES stateknot.run_retention_policies (tenant_id, revision) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id, journal_sequence)
        REFERENCES stateknot.run_events (tenant_id, run_id, sequence) ON DELETE RESTRICT,
    CHECK (terminal_at <= journal_recorded_at AND journal_recorded_at <= recorded_at)
);

REVOKE ALL ON TABLE stateknot.run_retention_policies,
    stateknot.run_legal_holds, stateknot.run_retirements FROM PUBLIC;

CREATE FUNCTION stateknot.reject_run_retention_edit() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog
AS $$
BEGIN
    RAISE EXCEPTION 'Run retention evidence is immutable' USING ERRCODE = '55000';
END;
$$;
REVOKE ALL ON FUNCTION stateknot.reject_run_retention_edit() FROM PUBLIC;

CREATE TRIGGER run_retention_policies_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON stateknot.run_retention_policies
    FOR EACH STATEMENT EXECUTE FUNCTION stateknot.reject_run_retention_edit();
CREATE TRIGGER run_legal_holds_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON stateknot.run_legal_holds
    FOR EACH STATEMENT EXECUTE FUNCTION stateknot.reject_run_retention_edit();
CREATE TRIGGER run_retirements_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON stateknot.run_retirements
    FOR EACH STATEMENT EXECUTE FUNCTION stateknot.reject_run_retention_edit();

CREATE FUNCTION stateknot.lock_run_retention_tenant(p_tenant text, p_operation uuid)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Run retention requires READ COMMITTED' USING ERRCODE = '22023';
    END IF;
    IF p_tenant IS NULL OR octet_length(p_tenant) NOT BETWEEN 1 AND 128
        OR p_tenant !~ '^[A-Za-z0-9._:-]+$' OR p_tenant IN ('.', '..')
        OR p_operation IS NULL OR NOT stateknot.is_uuid_v7(p_operation) THEN
        RAISE EXCEPTION 'invalid Run retention tenant or operation' USING ERRCODE = '22023';
    END IF;
    -- In READ COMMITTED the next query of the volatile caller sees commits
    -- made by the previous lock owner, even if the caller had to wait here.
    PERFORM pg_advisory_xact_lock(hashtextextended('stateknot.run_retention.v1/' || p_tenant, 0));
END;
$$;
REVOKE ALL ON FUNCTION stateknot.lock_run_retention_tenant(text, uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.lock_run_retention_target(p_tenant text, p_run uuid)
RETURNS stateknot.runs LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $$
DECLARE
    target stateknot.runs;
BEGIN
    IF p_run IS NULL OR NOT stateknot.is_uuid_v7(p_run) THEN
        RAISE EXCEPTION 'invalid Run retention target' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO target
        FROM stateknot.runs
        WHERE tenant_id = p_tenant AND run_id = p_run
        FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Run retention target not found' USING ERRCODE = 'P0002';
    END IF;
    RETURN target;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.lock_run_retention_target(text, uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.require_new_run_retention_operation(p_tenant text, p_operation uuid)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog
AS $$
BEGIN
    -- Operation IDs are scoped to the tenant across all three ledgers.
    -- The tenant lock serializes this cross-table uniqueness check.
    IF EXISTS (SELECT 1 FROM stateknot.run_retention_policies
               WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_legal_holds
                   WHERE tenant_id = p_tenant AND operation_id = p_operation)
        OR EXISTS (SELECT 1 FROM stateknot.run_retirements
                   WHERE tenant_id = p_tenant AND operation_id = p_operation) THEN
        RAISE EXCEPTION 'Run retention operation conflicts with a durable receipt'
            USING ERRCODE = '23505';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.require_new_run_retention_operation(text, uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.put_run_retention_policy(
    p_tenant text, p_operation uuid, p_expected_revision bigint, p_terminal_age_seconds integer
) RETURNS stateknot.run_retention_policies
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    receipt stateknot.run_retention_policies;
    previous_revision bigint;
BEGIN
    PERFORM stateknot.lock_run_retention_tenant(p_tenant, p_operation);
    IF p_expected_revision IS NULL OR p_expected_revision < 0 OR p_terminal_age_seconds < 0 THEN
        RAISE EXCEPTION 'invalid Run retention policy revision or age' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO receipt FROM stateknot.run_retention_policies
        WHERE tenant_id = p_tenant AND operation_id = p_operation;
    IF FOUND THEN
        IF receipt.revision - 1 <> p_expected_revision
            OR receipt.terminal_age_seconds IS DISTINCT FROM p_terminal_age_seconds THEN
            RAISE EXCEPTION 'Run retention policy operation conflicts with its durable receipt'
                USING ERRCODE = '23505';
        END IF;
        RETURN receipt;
    END IF;
    PERFORM stateknot.require_new_run_retention_operation(p_tenant, p_operation);

    SELECT revision INTO previous_revision FROM stateknot.run_retention_policies
        WHERE tenant_id = p_tenant ORDER BY revision DESC LIMIT 1;
    previous_revision := coalesce(previous_revision, 0);
    IF previous_revision <> p_expected_revision THEN
        RAISE EXCEPTION 'Run retention policy revision changed' USING ERRCODE = '40001';
    END IF;
    INSERT INTO stateknot.run_retention_policies
        (tenant_id, revision, operation_id, terminal_age_seconds, recorded_at, recorded_by)
        VALUES (p_tenant, previous_revision + 1, p_operation, p_terminal_age_seconds,
                clock_timestamp(), session_user)
        RETURNING * INTO receipt;
    RETURN receipt;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.put_run_retention_policy(text, uuid, bigint, integer) FROM PUBLIC;

CREATE FUNCTION stateknot.place_run_legal_hold(p_tenant text, p_run uuid, p_hold uuid)
RETURNS stateknot.run_legal_holds
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    receipt stateknot.run_legal_holds;
BEGIN
    PERFORM stateknot.lock_run_retention_tenant(p_tenant, p_hold);
    SELECT * INTO receipt FROM stateknot.run_legal_holds
        WHERE tenant_id = p_tenant AND operation_id = p_hold;
    IF FOUND THEN
        IF receipt.run_id IS DISTINCT FROM p_run OR receipt.action <> 'placed' THEN
            RAISE EXCEPTION 'Run legal hold placement conflicts with its durable receipt'
                USING ERRCODE = '23505';
        END IF;
        RETURN receipt;
    END IF;
    PERFORM stateknot.require_new_run_retention_operation(p_tenant, p_hold);
    PERFORM stateknot.lock_run_retention_target(p_tenant, p_run);

    -- A hold can still protect data behind a logical retirement marker.
    INSERT INTO stateknot.run_legal_holds
        (tenant_id, run_id, hold_id, action, operation_id, recorded_at, recorded_by)
        VALUES (p_tenant, p_run, p_hold, 'placed', p_hold, clock_timestamp(), session_user)
        RETURNING * INTO receipt;
    RETURN receipt;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.place_run_legal_hold(text, uuid, uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.release_run_legal_hold(p_tenant text, p_run uuid, p_hold uuid, p_operation uuid)
RETURNS stateknot.run_legal_holds
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    receipt stateknot.run_legal_holds;
BEGIN
    PERFORM stateknot.lock_run_retention_tenant(p_tenant, p_operation);
    IF p_hold IS NULL OR NOT stateknot.is_uuid_v7(p_hold) THEN
        RAISE EXCEPTION 'invalid Run legal hold identity' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO receipt FROM stateknot.run_legal_holds
        WHERE tenant_id = p_tenant AND operation_id = p_operation;
    IF FOUND THEN
        IF receipt.run_id IS DISTINCT FROM p_run OR receipt.hold_id <> p_hold
            OR receipt.action <> 'released' THEN
            RAISE EXCEPTION 'Run legal hold release conflicts with its durable receipt'
                USING ERRCODE = '23505';
        END IF;
        RETURN receipt;
    END IF;
    PERFORM stateknot.require_new_run_retention_operation(p_tenant, p_operation);
    PERFORM stateknot.lock_run_retention_target(p_tenant, p_run);

    IF NOT EXISTS (SELECT 1 FROM stateknot.run_legal_holds
                   WHERE tenant_id = p_tenant AND run_id = p_run AND hold_id = p_hold AND action = 'placed')
        OR EXISTS (SELECT 1 FROM stateknot.run_legal_holds
                   WHERE tenant_id = p_tenant AND run_id = p_run AND hold_id = p_hold AND action = 'released') THEN
        RAISE EXCEPTION 'Run legal hold is not active' USING ERRCODE = '55000';
    END IF;
    INSERT INTO stateknot.run_legal_holds
        (tenant_id, run_id, hold_id, action, operation_id, recorded_at, recorded_by)
        VALUES (p_tenant, p_run, p_hold, 'released', p_operation, clock_timestamp(), session_user)
        RETURNING * INTO receipt;
    RETURN receipt;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.release_run_legal_hold(text, uuid, uuid, uuid) FROM PUBLIC;

CREATE FUNCTION stateknot.retire_run(p_tenant text, p_run uuid, p_operation uuid, p_expected_revision bigint)
RETURNS stateknot.run_retirements
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $$
DECLARE
    receipt stateknot.run_retirements;
    policy stateknot.run_retention_policies;
    target stateknot.runs;
    observed_at timestamptz(6);
BEGIN
    PERFORM stateknot.lock_run_retention_tenant(p_tenant, p_operation);
    IF p_expected_revision IS NULL OR p_expected_revision < 0 THEN
        RAISE EXCEPTION 'invalid Run retirement policy revision' USING ERRCODE = '22023';
    END IF;
    SELECT * INTO receipt FROM stateknot.run_retirements
        WHERE tenant_id = p_tenant AND operation_id = p_operation;
    IF FOUND THEN
        IF receipt.run_id IS DISTINCT FROM p_run OR receipt.policy_revision <> p_expected_revision THEN
            RAISE EXCEPTION 'Run retirement operation conflicts with its durable receipt'
                USING ERRCODE = '23505';
        END IF;
        RETURN receipt;
    END IF;
    PERFORM stateknot.require_new_run_retention_operation(p_tenant, p_operation);
    SELECT * INTO target FROM stateknot.lock_run_retention_target(p_tenant, p_run);

    IF EXISTS (SELECT 1 FROM stateknot.run_retirements
               WHERE tenant_id = p_tenant AND run_id = p_run) THEN
        RAISE EXCEPTION 'Run is already retired under another operation' USING ERRCODE = '23505';
    END IF;
    SELECT * INTO policy FROM stateknot.run_retention_policies
        WHERE tenant_id = p_tenant ORDER BY revision DESC LIMIT 1;
    IF coalesce(policy.revision, 0) <> p_expected_revision THEN
        RAISE EXCEPTION 'Run retirement policy revision changed' USING ERRCODE = '40001';
    END IF;
    IF policy.terminal_age_seconds IS NULL THEN
        RAISE EXCEPTION 'Run retirement is disabled by tenant policy' USING ERRCODE = '55000';
    END IF;

    observed_at := clock_timestamp();
    -- Require the current terminal projection and the exact retained head.
    -- Use lifecycle changed_at for age so later trusted audit events do not
    -- reset the terminal age. A clock anomaly or incomplete anchor fails closed.
    IF target.lifecycle_status NOT IN ('succeeded', 'failed', 'cancelled')
        OR target.lease_attempt_id IS NOT NULL OR target.quarantined_at IS NOT NULL
        OR target.unresolved_wait_count <> 0 OR target.journal_sequence IS NULL
        OR NOT isfinite(target.changed_at) OR NOT isfinite(target.journal_recorded_at)
        OR target.journal_recorded_at < target.changed_at
        OR observed_at < target.journal_recorded_at
        OR EXTRACT(EPOCH FROM observed_at) - EXTRACT(EPOCH FROM target.changed_at)
            < policy.terminal_age_seconds
        OR NOT EXISTS (SELECT 1 FROM stateknot.run_events
                       WHERE tenant_id = p_tenant AND run_id = p_run
                         AND sequence = target.journal_sequence AND event_id = target.journal_event_id
                         AND recorded_at = target.journal_recorded_at AND event_digest = target.journal_digest) THEN
        RAISE EXCEPTION 'Run has no eligible terminal head' USING ERRCODE = '55000';
    END IF;

    -- This profile covers one isolated Run. An open dependency or any
    -- independent child ownership requires a separately qualified disposition.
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
        RAISE EXCEPTION 'Run retirement is blocked by a hold or unresolved dependency' USING ERRCODE = '55000';
    END IF;

    -- This writes only retention metadata. Owning/replay reads remain intact,
    -- and any future archive or deletion must check dependencies and holds again.
    INSERT INTO stateknot.run_retirements
        (tenant_id, run_id, operation_id, policy_revision, terminal_at, terminal_lifecycle_revision,
         journal_sequence, journal_event_id, journal_recorded_at, journal_digest, recorded_at, recorded_by)
        VALUES (p_tenant, p_run, p_operation, policy.revision, target.changed_at, target.lifecycle_revision,
                target.journal_sequence, target.journal_event_id, target.journal_recorded_at,
                target.journal_digest, observed_at, session_user)
        RETURNING * INTO receipt;
    RETURN receipt;
END;
$$;
REVOKE ALL ON FUNCTION stateknot.retire_run(text, uuid, uuid, bigint) FROM PUBLIC;
