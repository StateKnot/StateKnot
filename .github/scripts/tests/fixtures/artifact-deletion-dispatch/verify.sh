#!/usr/bin/env bash
# Copyright 2026 StateKnot contributors
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

container=${1:?expected the PostgreSQL test service container ID}
major=${2:?expected the matrix server major}
[[ $container =~ ^[0-9a-f]{12,64}$ && $major =~ ^(16|17)$ ]]
repo=$(git rev-parse --show-toplevel)
here=$(cd -- "$(dirname -- "$0")" && pwd)
migrations="$repo/crates/stateknot-store-postgres/migrations"
logs=$(mktemp -d)
admin=postgres
database=stateknot_dispatch_qualification
owner=r2_dispatch_fixture_owner
operator=r2_dispatch_operator
roles=(r2_dispatch_fixture_owner r2_dispatch_sender r2_dispatch_observer r2_dispatch_operator r2_dispatch_archiver r2_dispatch_unprivileged)
hold_roles=false
hold_db=false
holder_pid=''
contender_pid=''
psql_client=(docker exec -i "$container" psql -X -qAt -v ON_ERROR_STOP=1)
admin_sql() { "${psql_client[@]}" -U postgres -d postgres "$@"; }
pg_as() {
  local login=$1
  shift
  "${psql_client[@]}" -U "$login" -d "$database" "$@"
}

cleanup() {
  local result=$?
  trap - EXIT
  if [[ -n $holder_pid ]]; then kill "$holder_pid" 2>/dev/null || true; fi
  if [[ -n $contender_pid ]]; then kill "$contender_pid" 2>/dev/null || true; fi
  if [[ $hold_db == true ]]; then admin_sql -c "DROP DATABASE $database WITH (FORCE)" || result=1; fi
  if [[ $hold_roles == true ]]; then
    local role_names
    role_names=$(IFS=,; echo "${roles[*]}")
    admin_sql -c "DROP ROLE $role_names" || result=1
  fi
  rm -rf -- "$logs"
  exit "$result"
}
trap cleanup EXIT

[[ $(admin_sql -c "SELECT current_setting('server_version_num')::integer / 10000") == "$major" ]]
admin_sql -c "SELECT 'postgres_version=' || current_setting('server_version')"
# A conflicting name aborts this transaction before cleanup assumes ownership.
printf 'CREATE ROLE %s LOGIN NOINHERIT;\n' "${roles[@]}" | admin_sql --single-transaction -f -
hold_roles=true
admin_sql -c "CREATE DATABASE $database OWNER $owner"
hold_db=true

# Apply the repository's historical DDL to an empty isolated database. The
# existing Rust migration suite verifies SQLx checksums separately.
for ((version=1; version<=46; version++)); do
  printf -v number '%04d' "$version"
  paths=("$migrations"/"$number"_*.sql)
  [[ ${#paths[@]} == 1 && -f ${paths[0]} ]]
  pg_as "$owner" --single-transaction -f - <"${paths[0]}"
done
pg_as "$owner" <"$here/fixtures.sql"
pg_as "$owner" --single-transaction -f - <"$migrations/0047_artifact_publication_delete_dispatches.sql"
pg_as "$owner" <"$here/qualify.sql"

wait_for_session() {
  local app=$1 predicate=$2
  local result
  for ((attempt=0; attempt<100; attempt++)); do
    result=$(pg_as "$admin" -c "SELECT EXISTS (
      SELECT FROM pg_stat_activity WHERE datname=current_database()
        AND application_name='$app' AND ($predicate));")
    if [[ "$result" == t ]]; then
      return
    fi
    sleep .1
  done
  printf 'Session %s did not satisfy %s\n' "$app" "$predicate" >&2
  cat "$logs/$app.log" >&2
  return 1
}

race() {
  local name=$1 holder=$2 holder_sql=$3 contender=$4 contender_sql=$5
  local holder_app="r2_47_${name}_holder" contender_app="r2_47_${name}_contender"
  local fifo="$logs/$name.fifo"
  mkfifo "$fifo"
  pg_as "$holder" <"$fifo" >"$logs/$holder_app.log" 2>&1 &
  holder_pid=$!
  exec 9>"$fifo"
  printf '%s\n' "SET application_name='$holder_app';" 'SET statement_timeout = 30000;' 'BEGIN;' "$holder_sql" >&9
  wait_for_session "$holder_app" "state='idle in transaction' AND query <> 'BEGIN;'"
  {
    printf '%s\n' "SET application_name='$contender_app';" 'SET statement_timeout = 30000;' "$contender_sql"
  } | pg_as "$contender" >"$logs/$contender_app.log" 2>&1 &
  contender_pid=$!
  wait_for_session "$contender_app" "wait_event_type='Lock' AND wait_event='advisory' AND
    (SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND application_name='$holder_app') =
    ANY(pg_blocking_pids(pg_stat_activity.pid))"
  printf '%s\n' 'COMMIT;' '\q' >&9
  exec 9>&-
  wait "$holder_pid" || { cat "$logs/$holder_app.log" >&2; return 1; }
  holder_pid=''
  wait "$contender_pid" || { cat "$logs/$contender_app.log" >&2; return 1; }
  contender_pid=''
  rm "$fifo"
  printf 'passed=%s\n' "$name"
}

# The two independent operator sessions contend on the actual tenant advisory
# lock. They must both commit while the old provider request remains unresolved.
race hold_and_disabled_policy_during_legacy_incident "$operator" \
  "SELECT stateknot.place_run_legal_hold(tenant,run_id,hold_op) FROM public.r2_dispatch_fixture WHERE tenant='dispatch-main';" \
  "$operator" \
  "SELECT stateknot.put_run_retention_policy(tenant,policy_change_op,1,NULL::integer) FROM public.r2_dispatch_fixture WHERE tenant='dispatch-main';"

pg_as "$owner" <"$here/recovery.sql"
pg_as "$owner" <<'SQL'
DO $assert$
BEGIN
  IF NOT EXISTS (
      SELECT FROM stateknot.artifact_publication_delete_dispatches
      WHERE tenant_id = 'dispatch-main'
        AND dispatched_by = 'r2_dispatch_sender'
        AND absence_recorded_by = 'r2_dispatch_observer'
        AND dispatched_at <= absence_observed_at
        AND absence_observed_at <= absence_recorded_at
  ) OR EXISTS (
    SELECT * FROM public.r2_restored_dispatches WHERE tenant_id='dispatch-other'
    EXCEPT SELECT * FROM stateknot.artifact_publication_delete_dispatches WHERE tenant_id='dispatch-other'
  ) OR EXISTS (
    SELECT FROM stateknot.run_legal_holds WHERE tenant_id='dispatch-other'
  ) OR EXISTS (
    SELECT FROM stateknot.run_retention_policies WHERE tenant_id='dispatch-other' AND revision <> 1
  ) OR EXISTS (
    SELECT * FROM public.r2_dispatch_before_upgrade
    EXCEPT SELECT * FROM public.r2_dispatch_prerequisites
  ) THEN
    RAISE EXCEPTION 'recovery lost actor identity or changed the retained evidence';
  END IF;
END;
$assert$;
SQL
printf 'passed=retained_original_archive_and_replacement\n'
