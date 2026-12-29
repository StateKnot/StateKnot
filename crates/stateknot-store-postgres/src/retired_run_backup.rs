// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Database evidence for a retired Run in a native `PostgreSQL` logical backup.

use std::num::NonZeroU32;

#[allow(clippy::wildcard_imports)]
use super::*;

#[path = "retired_run_backup/artifacts.rs"]
mod artifacts;
pub use artifacts::{
    RetiredRunArtifactInventory, RetiredRunArtifactObject, VerifiedRetiredRunArtifactInventory,
};

#[path = "retired_run_backup/history.rs"]
mod history;

const FORMAT_VERSION: u8 = 1;
const OPERATION: &str = "retired Run backup evidence";
const HOLD_PAGE_SIZE: u32 = 64;

const BACKUP_SCHEMA: &str = r"
SELECT pg_catalog.current_setting('server_version_num')::integer / 10000,
       pg_catalog.sha256(pg_catalog.convert_to(
           jsonb_agg(jsonb_build_array(version, encode(checksum, 'hex'), success)
                     ORDER BY version)::text, 'UTF8'))
FROM public._sqlx_migrations
";

const RETIREMENT_AUTHORITY: &str = r"
SELECT mark.operation_id,
       mark.policy_revision,
       (run.lifecycle_status IN ('succeeded', 'failed', 'cancelled')
        AND run.lease_attempt_id IS NULL AND run.quarantined_at IS NULL
        AND run.unresolved_wait_count = 0
        AND ROW(run.lifecycle_revision, run.changed_at, run.journal_sequence,
                run.journal_event_id, run.journal_recorded_at, run.journal_digest)
            IS NOT DISTINCT FROM
            ROW(mark.terminal_lifecycle_revision, mark.terminal_at, mark.journal_sequence,
                mark.journal_event_id, mark.journal_recorded_at, mark.journal_digest)
       ) AS matches_run,
       admission.run_id IS NOT NULL AS has_admission,
       submitted.key_digest AS submission_key_digest,
       pg_catalog.sha256(pg_catalog.convert_to(jsonb_build_array(
           to_jsonb(mark), to_jsonb(policy), to_jsonb(run), to_jsonb(admission), to_jsonb(submitted)
       )::text, 'UTF8')) AS digest
FROM stateknot.run_retirements mark
JOIN stateknot.run_retention_policies policy
  ON policy.tenant_id=mark.tenant_id AND policy.revision=mark.policy_revision
JOIN stateknot.runs run
  ON run.tenant_id=mark.tenant_id AND run.run_id=mark.run_id
LEFT JOIN stateknot.agent_admissions admission
  ON admission.tenant_id=mark.tenant_id AND admission.run_id=mark.run_id
LEFT JOIN stateknot.agent_submission_keys submitted
  ON submitted.tenant_id=mark.tenant_id AND submitted.run_id=mark.run_id
WHERE mark.tenant_id=$1 AND mark.run_id=$2
";

const BACKUP_HOLD_PAGE: &str = r"
SELECT hold.hold_id, hold.action,
       pg_catalog.sha256(pg_catalog.convert_to(to_jsonb(hold)::text, 'UTF8'))
FROM stateknot.run_legal_holds hold
WHERE hold.tenant_id=$1 AND hold.run_id=$2
  AND ($3::uuid IS NULL OR (hold.hold_id, hold.action) > ($3, $4))
ORDER BY hold.hold_id, hold.action
LIMIT $5
";

/// Database evidence for one exact retired Run in an operator-controlled backup.
///
/// Save this value beside the integrity-protected backup manifest. It binds the
/// retirement and recovery observations to the exported database snapshot.
/// Object storage, encryption and archive retention require separate evidence.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredRunBackupEvidence {
    format_version: u8,
    postgres_major: i32,
    migration_ledger_digest: Digest,
    tenant_id: TenantId,
    run_id: RunId,
    retirement_operation_id: String,
    policy_revision: i64,
    authority_digest: Digest,
    first_head: JournalHead,
    last_head: JournalHead,
    journal_entries: u32,
    checkpoint_head: Option<CheckpointHead>,
    checkpoints: u32,
}

impl RetiredRunBackupEvidence {
    fn require_current_format(&self) -> Result<(), StoreError> {
        if self.format_version != FORMAT_VERSION {
            return Err(StoreError::RetiredRunBackupMismatch);
        }
        Ok(())
    }

    /// Returns the tenant of the retired Run.
    #[must_use]
    pub const fn tenant_id(&self) -> &TenantId {
        &self.tenant_id
    }

    /// Returns the retired Run's identity.
    #[must_use]
    pub const fn run_id(&self) -> RunId {
        self.run_id
    }

    /// Returns the operation that recorded the original retirement.
    #[must_use]
    pub fn retirement_operation_id(&self) -> &str {
        &self.retirement_operation_id
    }

    /// Returns the source Run and retention authority digest.
    #[must_use]
    pub const fn authority_digest(&self) -> Digest {
        self.authority_digest
    }

    /// Returns the first verified Journal head.
    #[must_use]
    pub const fn first_head(&self) -> &JournalHead {
        &self.first_head
    }

    /// Returns the exact verified Journal head from the retirement marker.
    #[must_use]
    pub const fn last_head(&self) -> &JournalHead {
        &self.last_head
    }

    /// Returns the total verified Journal entries in this backup observation.
    #[must_use]
    pub const fn journal_entries(&self) -> u32 {
        self.journal_entries
    }

    /// Returns the total verified Checkpoints in this backup observation.
    #[must_use]
    pub const fn checkpoints(&self) -> u32 {
        self.checkpoints
    }
}

/// Holds the read-only transaction backing a native `PostgreSQL` backup snapshot.
///
/// Pass the identifier to the backup tool for the same database. Keep this
/// handle alive until the tool succeeds. Dropping the handle releases the
/// transaction and any further attempts to import the snapshot will fail.
#[must_use]
pub struct RetiredRunBackupSnapshot<'store> {
    transaction: Transaction<'store, Postgres>,
    snapshot_id: String,
    evidence: RetiredRunBackupEvidence,
}

impl RetiredRunBackupSnapshot<'_> {
    /// Returns the identifier for `PostgreSQL`'s snapshot import option.
    #[must_use]
    pub fn snapshot_id(&self) -> &str {
        &self.snapshot_id
    }

    /// Returns the trusted source observation to carry with the backup.
    #[must_use]
    pub const fn evidence(&self) -> &RetiredRunBackupEvidence {
        &self.evidence
    }

    /// Closes the read-only transaction after successful backup completion.
    ///
    /// # Errors
    /// Returns a database error if the transaction could not be completed.
    pub async fn finish(self) -> Result<(), StoreError> {
        self.transaction
            .commit()
            .await
            .map_err(|source| StoreError::database(OPERATION, source))
    }
}

impl PostgresStore {
    /// Verifies a retired Run and exports the same read-only `PostgreSQL` snapshot.
    ///
    /// Use a trusted backup credential with access to retention metadata and
    /// recovery relations. The observed Run must still match the exact terminal
    /// head in the retirement marker. This profile verifies root Checkpoint
    /// lineage. Runs with scoped Checkpoints need a separate recovery profile.
    /// The record limit bounds the verified
    /// Journal and Checkpoint history together and the hold history separately.
    ///
    /// # Errors
    /// Returns an unavailable or over-limit retirement observation, an integrity
    /// failure, or a database error.
    pub async fn begin_retired_run_backup(
        &self,
        tenant_id: &TenantId,
        run_id: RunId,
        max_records: NonZeroU32,
    ) -> Result<RetiredRunBackupSnapshot<'_>, StoreError> {
        let mut transaction = self.begin_repeatable_read(OPERATION).await?;
        let evidence = Box::pin(observe(&mut transaction, tenant_id, run_id, max_records)).await?;
        let snapshot_id = query_scalar("SELECT pg_catalog.pg_export_snapshot()")
            .fetch_one(&mut *transaction)
            .await
            .map_err(|source| StoreError::database("export backup snapshot", source))?;
        Ok(RetiredRunBackupSnapshot {
            transaction,
            snapshot_id,
            evidence,
        })
    }

    /// Compares a Run in an isolated restored database to its trusted source evidence.
    ///
    /// Connect an independent Store to the restored backup using the matching
    /// schema and `PostgreSQL` major version. Use the source evidence from the
    /// integrity-protected manifest.
    ///
    /// # Errors
    /// Returns an evidence mismatch, an unavailable or over-limit observation,
    /// an integrity failure, or a database error.
    pub async fn verify_retired_run_backup(
        &self,
        expected: &RetiredRunBackupEvidence,
        max_records: NonZeroU32,
    ) -> Result<(), StoreError> {
        expected.require_current_format()?;
        let mut transaction = self.begin_repeatable_read(OPERATION).await?;
        verify_backup_in_snapshot(&mut transaction, expected, max_records).await?;
        transaction
            .commit()
            .await
            .map_err(|source| StoreError::database(OPERATION, source))
    }
}

async fn verify_backup_in_snapshot(
    transaction: &mut Transaction<'_, Postgres>,
    expected: &RetiredRunBackupEvidence,
    max_records: NonZeroU32,
) -> Result<(), StoreError> {
    let observed = Box::pin(observe(
        transaction,
        expected.tenant_id(),
        expected.run_id(),
        max_records,
    ))
    .await?;
    if observed != *expected {
        return Err(StoreError::RetiredRunBackupMismatch);
    }
    Ok(())
}

struct RetirementAuthority {
    operation_id: Uuid,
    policy_revision: i64,
    matches_run: bool,
    has_admission: bool,
    submission_key_digest: Option<Vec<u8>>,
    digest: Vec<u8>,
}

impl<'row> FromRow<'row, PgRow> for RetirementAuthority {
    fn from_row(row: &'row PgRow) -> Result<Self, sqlx_core::Error> {
        Ok(Self {
            operation_id: row.try_get("operation_id")?,
            policy_revision: row.try_get("policy_revision")?,
            matches_run: row.try_get("matches_run")?,
            has_admission: row.try_get("has_admission")?,
            submission_key_digest: row.try_get("submission_key_digest")?,
            digest: row.try_get("digest")?,
        })
    }
}

async fn observe(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_id: &TenantId,
    run_id: RunId,
    max_records: NonZeroU32,
) -> Result<RetiredRunBackupEvidence, StoreError> {
    // Normalize the PostgreSQL JSON representation before hashing any rows.
    query(
        "SELECT pg_catalog.set_config('TimeZone', 'UTC', true),
                pg_catalog.set_config('DateStyle', 'ISO, YMD', true),
                pg_catalog.set_config('bytea_output', 'hex', true)",
    )
    .execute(&mut **transaction)
    .await
    .map_err(|source| StoreError::database(OPERATION, source))?;
    let authority = query_as::<_, RetirementAuthority>(RETIREMENT_AUTHORITY)
        .bind(tenant_id.as_str())
        .bind(*run_id.as_uuid())
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|source| StoreError::database(OPERATION, source))?
        .filter(|row| row.matches_run)
        .ok_or(StoreError::RetiredRunBackupUnavailable)?;

    let run = read_backup_run(transaction, tenant_id, run_id, &authority).await?;
    let history = Box::pin(history::observe_history(
        transaction,
        tenant_id,
        run_id,
        &run,
        max_records,
    ))
    .await?;
    let authority_digest = bind_legal_holds(
        transaction,
        tenant_id,
        run_id,
        backup_digest(&authority.digest)?,
        max_records,
    )
    .await?;
    let (postgres_major, migrations) = query_as::<_, (i32, Vec<u8>)>(BACKUP_SCHEMA)
        .fetch_one(&mut **transaction)
        .await
        .map_err(|source| StoreError::database(OPERATION, source))?;
    Ok(RetiredRunBackupEvidence {
        format_version: FORMAT_VERSION,
        postgres_major,
        migration_ledger_digest: backup_digest(&migrations)?,
        tenant_id: tenant_id.clone(),
        run_id,
        retirement_operation_id: authority.operation_id.hyphenated().to_string(),
        policy_revision: authority.policy_revision,
        authority_digest,
        first_head: history.first_head,
        last_head: history.last_head,
        journal_entries: history.journal_entries,
        checkpoint_head: history.checkpoint_head,
        checkpoints: history.checkpoints,
    })
}

async fn read_backup_run(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_id: &TenantId,
    run_id: RunId,
    authority: &RetirementAuthority,
) -> Result<StoredRun, StoreError> {
    if !authority.has_admission {
        return Box::pin(PostgresStore::read_run(transaction, tenant_id, run_id)).await;
    }

    let admission = Box::pin(PostgresStore::read_agent_admission(
        transaction,
        tenant_id,
        run_id,
        AgentRunVisibility::Owning,
    ))
    .await?;
    if let Some(raw_key_digest) = authority.submission_key_digest.as_deref() {
        let key_digest = backup_digest(raw_key_digest)?;
        let row = load_agent_submission_row(transaction, tenant_id, key_digest)
            .await?
            .ok_or_else(|| StoreError::corrupt("backup Agent submission key"))?;
        let submission = verify_agent_submission(&row, key_digest, admission)?;
        Ok(submission.admission().run().clone())
    } else {
        Ok(admission.run().clone())
    }
}

async fn bind_legal_holds(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_id: &TenantId,
    run_id: RunId,
    mut digest: Digest,
    max_records: NonZeroU32,
) -> Result<Digest, StoreError> {
    let mut cursor: Option<(Uuid, String)> = None;
    let mut remaining = max_records.get();
    loop {
        let limit = remaining.saturating_add(1).min(HOLD_PAGE_SIZE);
        let rows = query_as::<_, (Uuid, String, Vec<u8>)>(BACKUP_HOLD_PAGE)
            .bind(tenant_id.as_str())
            .bind(*run_id.as_uuid())
            .bind(cursor.as_ref().map(|(id, _)| *id))
            .bind(cursor.as_ref().map(|(_, action)| action.as_str()))
            .bind(i64::from(limit))
            .fetch_all(&mut **transaction)
            .await
            .map_err(|source| StoreError::database(OPERATION, source))?;
        let count = u32::try_from(rows.len()).map_err(|_| StoreError::RetiredRunBackupLimit)?;
        remaining = remaining
            .checked_sub(count)
            .ok_or(StoreError::RetiredRunBackupLimit)?;
        for (hold, action, hold_digest) in rows {
            let hold_digest = backup_digest(&hold_digest)?;
            let mut preimage = [0; 2 * Digest::SHA256_LEN];
            preimage[..Digest::SHA256_LEN].copy_from_slice(digest.as_bytes());
            preimage[Digest::SHA256_LEN..].copy_from_slice(hold_digest.as_bytes());
            digest = Digest::sha256(preimage);
            cursor = Some((hold, action));
        }
        if count < limit {
            return Ok(digest);
        }
    }
}

fn backup_digest(raw: &[u8]) -> Result<Digest, StoreError> {
    let bytes = raw
        .try_into()
        .map_err(|_| StoreError::corrupt("backup SHA-256 evidence"))?;
    Ok(Digest::from_sha256(bytes))
}
