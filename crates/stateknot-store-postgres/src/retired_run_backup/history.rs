// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroU32;

use sqlx_core::{query_as::query_as, transaction::Transaction};
use sqlx_postgres::Postgres;
use stateknot_core::{CheckpointHead, JournalEvent, JournalHead, RunId, TenantId};

use crate::{CheckpointLineagePageSize, JournalPageSize, PostgresStore, StoreError, StoredRun};

const JOURNAL_PAGE_RECORDS: u16 = 16;
const CHECKPOINT_PAGE_RECORDS: u8 = 4;

pub(super) struct BackupHistory {
    pub(super) first_head: JournalHead,
    pub(super) last_head: JournalHead,
    pub(super) checkpoint_head: Option<CheckpointHead>,
    pub(super) checkpoints: u32,
    pub(super) journal_entries: u32,
}

pub(super) async fn observe_history(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_id: &TenantId,
    run_id: RunId,
    run: &StoredRun,
    max_records: NonZeroU32,
) -> Result<BackupHistory, StoreError> {
    let provenance = run.lifecycle().provenance();
    let expected = run
        .journal_head()
        .filter(|head| head.tenant_id() == tenant_id && head.run_id() == run_id)
        .ok_or_else(|| StoreError::corrupt("retired Run backup journal head"))?;
    if provenance.tenant_id() != tenant_id || provenance.run_id() != run_id {
        return Err(StoreError::corrupt("retired Run backup scope"));
    }

    let journal_entries =
        u32::try_from(expected.sequence().get()).map_err(|_| StoreError::RetiredRunBackupLimit)?;
    let remaining = max_records
        .get()
        .checked_sub(journal_entries)
        .ok_or(StoreError::RetiredRunBackupLimit)?;
    // Count every namespace. This verifier can prove a complete root lineage.
    let (checkpoint_rows, has_scoped_checkpoints) = query_as::<_, (i64, bool)>(
        "SELECT count(*), coalesce(bool_or(graph_namespace <> ''), false) FROM (
             SELECT graph_namespace FROM stateknot.run_checkpoints
              WHERE tenant_id = $1 AND run_id = $2
              LIMIT $3
         ) AS bounded_checkpoints",
    )
    .bind(tenant_id.as_str())
    .bind(*run_id.as_uuid())
    .bind(i64::from(remaining) + 1)
    .fetch_one(&mut **transaction)
    .await
    .map_err(|source| StoreError::database("retired Run backup checkpoint count", source))?;
    let checkpoints =
        u32::try_from(checkpoint_rows).map_err(|_| StoreError::RetiredRunBackupLimit)?;
    if checkpoints > remaining {
        return Err(StoreError::RetiredRunBackupLimit);
    }
    if has_scoped_checkpoints {
        return Err(StoreError::RetiredRunBackupUnavailable);
    }

    let (first_head, last_head) = Box::pin(observe_journal(
        transaction,
        tenant_id,
        run_id,
        run,
        expected,
        journal_entries,
    ))
    .await?;
    let checkpoint_head = Box::pin(observe_checkpoints(
        transaction,
        tenant_id,
        run_id,
        run,
        expected,
        checkpoints,
    ))
    .await?;

    Ok(BackupHistory {
        first_head,
        last_head,
        checkpoint_head,
        checkpoints,
        journal_entries,
    })
}

async fn observe_journal(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_id: &TenantId,
    run_id: RunId,
    run: &StoredRun,
    expected: &JournalHead,
    mut remaining: u32,
) -> Result<(JournalHead, JournalHead), StoreError> {
    let mut first_head = None;
    let mut after = None;
    while remaining != 0 {
        let limit = u16::try_from(remaining)
            .unwrap_or(JOURNAL_PAGE_RECORDS)
            .min(JOURNAL_PAGE_RECORDS);
        let page = Box::pin(PostgresStore::read_journal_page(
            transaction,
            tenant_id,
            run_id,
            run,
            after.as_ref(),
            JournalPageSize::new(limit)?,
        ))
        .await?;
        let Some(first) = page.events().first() else {
            return Err(StoreError::corrupt("retired Run backup journal page"));
        };
        first_head.get_or_insert_with(|| first.head());
        after = page.events().last().map(JournalEvent::head);
        remaining = remaining
            .checked_sub(
                u32::try_from(page.events().len())
                    .map_err(|_| StoreError::RetiredRunBackupLimit)?,
            )
            .ok_or_else(|| StoreError::corrupt("retired Run backup journal count"))?;
        if page.has_more() != (remaining != 0) {
            return Err(StoreError::corrupt("retired Run backup journal count"));
        }
    }
    match (first_head, after) {
        (Some(first), Some(last)) if &last == expected => Ok((first, last)),
        _ => Err(StoreError::corrupt("retired Run backup journal boundary")),
    }
}

async fn observe_checkpoints(
    transaction: &mut Transaction<'_, Postgres>,
    tenant_id: &TenantId,
    run_id: RunId,
    run: &StoredRun,
    journal_head: &JournalHead,
    mut remaining: u32,
) -> Result<Option<CheckpointHead>, StoreError> {
    if run.checkpoint().is_some() != (remaining != 0) {
        return Err(StoreError::corrupt("retired Run backup checkpoint pointer"));
    }
    let mut tip = None;
    let mut from = None;
    while remaining != 0 {
        let limit = u8::try_from(remaining)
            .unwrap_or(CHECKPOINT_PAGE_RECORDS)
            .min(CHECKPOINT_PAGE_RECORDS);
        let page = Box::pin(PostgresStore::read_checkpoint_lineage_page(
            transaction,
            tenant_id,
            run_id,
            run,
            from.as_ref(),
            CheckpointLineagePageSize::new(limit)?,
        ))
        .await?;
        let Some(first) = page.checkpoints().first() else {
            return Err(StoreError::corrupt("retired Run backup checkpoint page"));
        };
        tip.get_or_insert_with(|| first.head());
        if page
            .checkpoints()
            .iter()
            .any(|checkpoint| checkpoint.journal_head().sequence() > journal_head.sequence())
        {
            return Err(StoreError::corrupt(
                "retired Run backup checkpoint boundary",
            ));
        }
        remaining = remaining
            .checked_sub(
                u32::try_from(page.checkpoints().len())
                    .map_err(|_| StoreError::RetiredRunBackupLimit)?,
            )
            .ok_or_else(|| StoreError::corrupt("retired Run backup checkpoint count"))?;
        from = page.next_cursor();
        if from.is_some() != (remaining != 0) {
            return Err(StoreError::corrupt("retired Run backup checkpoint count"));
        }
    }
    Ok(tip)
}
