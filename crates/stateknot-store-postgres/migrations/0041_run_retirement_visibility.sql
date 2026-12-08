-- Copyright 2026 StateKnot contributors
-- SPDX-License-Identifier: Apache-2.0

-- The trusted runtime checks this Boolean using the snapshot of the Run read.
-- The runtime receives EXECUTE through its role profile; the marker table
-- remains accessible only to the migration owner and retention operator.
CREATE FUNCTION stateknot.run_is_retired(p_tenant text, p_run uuid)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog
AS $visibility$
    SELECT EXISTS (
        SELECT FROM stateknot.run_retirements
        WHERE tenant_id = p_tenant AND run_id = p_run
    )
$visibility$;
REVOKE ALL ON FUNCTION stateknot.run_is_retired(text, uuid) FROM PUBLIC;
