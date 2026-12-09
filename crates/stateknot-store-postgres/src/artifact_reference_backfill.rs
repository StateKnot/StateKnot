// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Bounded backfill of typed reference receipts from retained native records.

use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};
use sqlx_core::{query_as::query_as, query_scalar::query_scalar, transaction::Transaction};
use sqlx_postgres::Postgres;
use stateknot_core::{
    InvocationId, JournalHead, ModelInvocationHistoryVerifier, ModelInvocationRevision,
    ModelInvocationState, RunId, RunRevision, TenantId, ToolInvocationRevision,
    ToolInvocationState,
};
use uuid::Uuid;

use crate::{StoreError, StoredRun, artifact_references};

use super::{
    ModelInvocationRow, PostgresStore, SELECT_MODEL_INVOCATION, ToolRevisionCheckpointVerification,
    child_runs, decode_model_invocation_intent, decode_model_invocation_revision, decode_run,
    fetch_locked_run_row, load_agent_admission_row, load_model_invocation_revision_row,
    nonnegative_model_invocation_revision, nonnegative_tool_invocation_revision,
    root_graph_barriers, to_database_time, validate_model_invocation_current_projection,
    verified_tool_revision_with_scope, verify_model_invocation_anchor,
    verify_stored_agent_admission,
};

const MAX_OWNERS_PER_PAGE: u32 = 16;
const OPERATION: &str = "backfill Artifact reference receipts";

/// An opaque, serializable continuation returned by the Artifact reference backfill.
///
/// The cursor is bound to the tenant, Run and exact observed lifecycle and journal
/// boundary. Persist it only after the corresponding page succeeds.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactReferenceBackfillCursor {
    tenant_id: TenantId,
    run_id: RunId,
    lifecycle_revision: RunRevision,
    journal_head: Option<JournalHead>,
    after: Source,
}

/// One committed page of historical Artifact reference receipt backfill.
#[derive(Clone, Debug)]
pub struct ArtifactReferenceBackfillPage {
    processed_owners: usize,
    next_cursor: Option<ArtifactReferenceBackfillCursor>,
}

impl ArtifactReferenceBackfillPage {
    /// Number of verified receipt owners, including identical receipts already present.
    #[must_use]
    pub const fn processed_owners(&self) -> usize {
        self.processed_owners
    }

    /// Continuation after the last scanned source, if more remain.
    ///
    /// A page may contain no receipt owners when it scans noncommitted revisions.
    #[must_use]
    pub const fn next_cursor(&self) -> Option<&ArtifactReferenceBackfillCursor> {
        self.next_cursor.as_ref()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
enum Source {
    AgentAdmission,
    ModelIntent(InvocationId),
    ModelRevision(InvocationId, ModelInvocationRevision),
    ToolRevision(InvocationId, ToolInvocationRevision),
    RunSucceeded,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum SourceKind {
    AgentAdmission,
    ModelIntent,
    ModelRevision,
    ToolRevision,
    RunSucceeded,
}

impl Source {
    const fn kind(self) -> SourceKind {
        match self {
            Self::AgentAdmission => SourceKind::AgentAdmission,
            Self::ModelIntent(_) => SourceKind::ModelIntent,
            Self::ModelRevision(..) => SourceKind::ModelRevision,
            Self::ToolRevision(..) => SourceKind::ToolRevision,
            Self::RunSucceeded => SourceKind::RunSucceeded,
        }
    }
}

impl PostgresStore {
    /// Backfills retained typed references for one Run, including logically retired Runs.
    ///
    /// Each transaction verifies up to 16 sources and their direct anchors.
    /// Retrying the same page revalidates any receipts already written. If the Run
    /// advances between pages, restart the scan without a cursor. This operation
    /// provides no coverage for opaque data or owners outside the supported typed fields.
    ///
    /// # Errors
    ///
    /// Returns a not-found error for a missing Run, an invalid cursor or page-size error,
    /// or a source integrity or database error. An error rolls back the entire page.
    pub async fn backfill_artifact_reference_receipts(
        &self,
        tenant: &TenantId,
        run_id: RunId,
        after: Option<&ArtifactReferenceBackfillCursor>,
        max_owners: NonZeroU32,
    ) -> Result<ArtifactReferenceBackfillPage, StoreError> {
        if max_owners.get() > MAX_OWNERS_PER_PAGE {
            return Err(StoreError::InvalidArtifactReferenceBackfillPageSize);
        }
        if after.is_some_and(|cursor| &cursor.tenant_id != tenant || cursor.run_id != run_id) {
            return Err(StoreError::InvalidArtifactReferenceBackfillCursor);
        }

        let mut transaction = self.begin_mutation(OPERATION).await?;
        let run = decode_run(fetch_locked_run_row(&mut transaction, tenant, run_id).await?)?;
        let lifecycle = run.lifecycle();
        if lifecycle.provenance().tenant_id() != tenant || lifecycle.provenance().run_id() != run_id
        {
            return Err(StoreError::corrupt("Artifact reference backfill Run scope"));
        }
        if let Some(cursor) = after
            && (cursor.lifecycle_revision != lifecycle.revision()
                || cursor.journal_head.as_ref() != run.journal_head()
                || !cursor_source_exists(&mut transaction, &run, cursor.after).await?)
        {
            return Err(StoreError::InvalidArtifactReferenceBackfillCursor);
        }

        let limit = usize::try_from(max_owners.get()).expect("bounded page size fits usize");
        let mut processed_owners = 0;
        let mut position = after.map(|cursor| cursor.after);
        let mut next_cursor = None;
        for scanned in 0..=limit {
            let Some(source) = next_source(&mut transaction, &run, position).await? else {
                break;
            };
            if scanned == limit {
                next_cursor = position.map(|after| ArtifactReferenceBackfillCursor {
                    tenant_id: tenant.clone(),
                    run_id,
                    lifecycle_revision: lifecycle.revision(),
                    journal_head: run.journal_head().cloned(),
                    after,
                });
                break;
            }
            if Box::pin(record_source(&mut transaction, &run, source)).await? {
                processed_owners += 1;
            }
            position = Some(source);
        }
        transaction
            .commit()
            .await
            .map_err(|source| StoreError::database(OPERATION, source))?;
        Ok(ArtifactReferenceBackfillPage {
            processed_owners,
            next_cursor,
        })
    }
}

async fn cursor_source_exists(
    transaction: &mut Transaction<'_, Postgres>,
    run: &StoredRun,
    source: Source,
) -> Result<bool, StoreError> {
    let owner = run.lifecycle().provenance();
    let (sql, invocation, revision) = match source {
        Source::AgentAdmission => (
            "SELECT EXISTS (SELECT FROM stateknot.agent_admissions WHERE tenant_id=$1 AND run_id=$2)",
            None,
            None,
        ),
        Source::ModelIntent(id) => (
            "SELECT EXISTS (SELECT FROM stateknot.model_invocations
               WHERE tenant_id=$1 AND run_id=$2 AND invocation_id=$3)",
            Some(id),
            None,
        ),
        Source::ModelRevision(id, revision) => (
            "SELECT EXISTS (SELECT FROM stateknot.model_invocation_revisions
               WHERE tenant_id=$1 AND run_id=$2 AND invocation_id=$3 AND revision=$4)",
            Some(id),
            Some(revision.get()),
        ),
        Source::ToolRevision(id, revision) => (
            "SELECT EXISTS (SELECT FROM stateknot.tool_invocation_revisions
               WHERE tenant_id=$1 AND run_id=$2 AND invocation_id=$3 AND revision=$4)",
            Some(id),
            Some(revision.get()),
        ),
        Source::RunSucceeded => return Ok(false),
    };
    let mut query = query_scalar(sql)
        .bind(owner.tenant_id().as_str())
        .bind(*owner.run_id().as_uuid());
    if let Some(invocation) = invocation {
        query = query.bind(*invocation.as_uuid());
    }
    if let Some(revision) = revision {
        query = query.bind(
            i64::try_from(revision)
                .map_err(|_| StoreError::InvalidArtifactReferenceBackfillCursor)?,
        );
    }
    query
        .fetch_one(&mut **transaction)
        .await
        .map_err(|source| StoreError::database(OPERATION, source))
}

async fn next_source(
    transaction: &mut Transaction<'_, Postgres>,
    run: &StoredRun,
    after: Option<Source>,
) -> Result<Option<Source>, StoreError> {
    let owner = run.lifecycle().provenance();
    let tenant = owner.tenant_id().as_str();
    let run_id = *owner.run_id().as_uuid();
    let kind = after.map(Source::kind);

    if after.is_none() && cursor_source_exists(transaction, run, Source::AgentAdmission).await? {
        return Ok(Some(Source::AgentAdmission));
    }
    if kind.is_none_or(|kind| kind <= SourceKind::ModelIntent) {
        let id = match after {
            Some(Source::ModelIntent(id)) => *id.as_uuid(),
            _ => Uuid::nil(),
        };
        let next = query_scalar::<_, Uuid>(
            "SELECT invocation_id FROM stateknot.model_invocations
             WHERE tenant_id=$1 AND run_id=$2 AND invocation_id>$3
             ORDER BY invocation_id LIMIT 1",
        )
        .bind(tenant)
        .bind(run_id)
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|source| StoreError::database(OPERATION, source))?;
        if let Some(id) = next {
            return Ok(Some(Source::ModelIntent(decode_invocation_id(id)?)));
        }
    }
    if kind.is_none_or(|kind| kind <= SourceKind::ModelRevision) {
        let (id, revision) = match after {
            Some(Source::ModelRevision(id, revision)) => (*id.as_uuid(), revision.get()),
            _ => (Uuid::nil(), 0),
        };
        if let Some((id, revision)) = next_revision(
            transaction,
            "SELECT invocation_id, revision
             FROM stateknot.model_invocation_revisions
             WHERE tenant_id=$1 AND run_id=$2 AND (invocation_id, revision)>($3, $4)
             ORDER BY invocation_id, revision LIMIT 1",
            tenant,
            run_id,
            id,
            revision,
        )
        .await?
        {
            let source = Source::ModelRevision(
                decode_invocation_id(id)?,
                nonnegative_model_invocation_revision(revision)?,
            );
            return Ok(Some(source));
        }
    }
    if kind.is_none_or(|kind| kind <= SourceKind::ToolRevision) {
        let (id, revision) = match after {
            Some(Source::ToolRevision(id, revision)) => (*id.as_uuid(), revision.get()),
            _ => (Uuid::nil(), 0),
        };
        if let Some((id, revision)) = next_revision(
            transaction,
            "SELECT invocation_id, revision
             FROM stateknot.tool_invocation_revisions
             WHERE tenant_id=$1 AND run_id=$2 AND (invocation_id, revision)>($3, $4)
             ORDER BY invocation_id, revision LIMIT 1",
            tenant,
            run_id,
            id,
            revision,
        )
        .await?
        {
            let source = Source::ToolRevision(
                decode_invocation_id(id)?,
                nonnegative_tool_invocation_revision(revision)?,
            );
            return Ok(Some(source));
        }
    }
    Ok(
        (after != Some(Source::RunSucceeded) && run.lifecycle().result().is_some())
            .then_some(Source::RunSucceeded),
    )
}

async fn next_revision(
    transaction: &mut Transaction<'_, Postgres>,
    sql: &'static str,
    tenant: &str,
    run_id: Uuid,
    invocation_id: Uuid,
    revision: u64,
) -> Result<Option<(Uuid, i64)>, StoreError> {
    let revision =
        i64::try_from(revision).map_err(|_| StoreError::InvalidArtifactReferenceBackfillCursor)?;
    query_as(sql)
        .bind(tenant)
        .bind(run_id)
        .bind(invocation_id)
        .bind(revision)
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|source| StoreError::database(OPERATION, source))
}

fn decode_invocation_id(id: Uuid) -> Result<InvocationId, StoreError> {
    InvocationId::from_uuid(id)
        .map_err(|_| StoreError::corrupt("Artifact reference backfill owner"))
}

async fn record_source(
    transaction: &mut Transaction<'_, Postgres>,
    run: &StoredRun,
    source: Source,
) -> Result<bool, StoreError> {
    let lifecycle = run.lifecycle();
    let owner = lifecycle.provenance();
    let tenant = owner.tenant_id();
    let run_id = owner.run_id();
    match source {
        Source::AgentAdmission => {
            let row = load_agent_admission_row(transaction, tenant, run_id)
                .await?
                .ok_or_else(|| StoreError::corrupt("Artifact reference backfill admission"))?;
            let admission =
                Box::pin(verify_stored_agent_admission(transaction, run.clone(), row)).await?;
            artifact_references::record_agent_admission(transaction, admission.admission()).await?;
        }
        Source::ModelIntent(id) => {
            let intent_record = Box::pin(verified_model_record(
                transaction,
                tenant,
                run_id,
                id,
                ModelInvocationRevision::INITIAL,
            ))
            .await?;
            artifact_references::record_model_intent(transaction, intent_record.intent()).await?;
        }
        Source::ModelRevision(id, revision) => {
            let invocation = Box::pin(verified_model_record(
                transaction,
                tenant,
                run_id,
                id,
                revision,
            ))
            .await?;
            if !matches!(invocation.state(), ModelInvocationState::Committed { .. }) {
                return Ok(false);
            }
            artifact_references::record_model_result(transaction, &invocation).await?;
        }
        Source::ToolRevision(id, revision) => {
            let (_, invocation) = Box::pin(verified_tool_revision_with_scope(
                transaction,
                tenant,
                run_id,
                id,
                revision,
                ToolRevisionCheckpointVerification::DirectAnchors,
            ))
            .await?;
            if !matches!(invocation.state(), ToolInvocationState::Committed { .. }) {
                return Ok(false);
            }
            artifact_references::record_tool_result(transaction, &invocation).await?;
        }
        Source::RunSucceeded => {
            let result = lifecycle
                .result()
                .ok_or_else(|| StoreError::corrupt("Artifact reference backfill Run result"))?;
            // The Run is still locked. Bind the receipt to its stored bytes even if
            // a compatible older wire representation serializes differently today.
            let bytes: Vec<u8> = query_scalar(
                "SELECT lifecycle_bytes FROM stateknot.runs WHERE tenant_id=$1 AND run_id=$2",
            )
            .bind(tenant.as_str())
            .bind(*run_id.as_uuid())
            .fetch_one(&mut **transaction)
            .await
            .map_err(|source| StoreError::database(OPERATION, source))?;
            verify_terminal_anchor(transaction, run, &bytes).await?;
            let revision = lifecycle.revision().to_string();
            artifact_references::record_run_succeeded(
                transaction,
                tenant,
                run_id,
                &revision,
                &bytes,
                result,
            )
            .await?;
        }
    }
    Ok(true)
}

async fn verify_terminal_anchor(
    transaction: &mut Transaction<'_, Postgres>,
    run: &StoredRun,
    lifecycle_bytes: &[u8],
) -> Result<(), StoreError> {
    let journal = run
        .journal_head()
        .ok_or_else(|| StoreError::corrupt("Artifact reference backfill terminal journal"))?;
    let tenant = journal.tenant_id();
    let run_id = journal.run_id();
    let sequence = i64::try_from(journal.sequence().get())
        .map_err(|_| StoreError::corrupt("Artifact reference backfill terminal sequence"))?;
    let (head_event, head_projection) =
        child_runs::anchored_event(transaction, tenant, run_id, sequence).await?;
    if head_event.head() != *journal {
        return Err(StoreError::corrupt(
            "Artifact reference backfill terminal journal",
        ));
    }
    let (event, projection) =
        if head_event.payload().kind().as_str() == root_graph_barriers::EVENT_KIND {
            (head_event, head_projection)
        } else if let Some(checkpoint) = run.checkpoint() {
            // A later audit event can advance the journal head without replacing
            // the successful Root barrier's checkpoint.
            let anchor_sequence = query_scalar::<_, i64>(
                "SELECT journal_sequence FROM stateknot.root_graph_barriers
             WHERE tenant_id=$1 AND run_id=$2 AND successor_checkpoint_id=$3
               AND disposition_kind='terminal'",
            )
            .bind(tenant.as_str())
            .bind(*run_id.as_uuid())
            .bind(*checkpoint.checkpoint_id().as_uuid())
            .fetch_optional(&mut **transaction)
            .await
            .map_err(|source| StoreError::database(OPERATION, source))?;
            let Some(anchor_sequence) = anchor_sequence else {
                return Ok(());
            };
            if anchor_sequence >= sequence {
                return Err(StoreError::corrupt(
                    "Artifact reference backfill Root terminal sequence",
                ));
            }
            child_runs::anchored_event(transaction, tenant, run_id, anchor_sequence).await?
        } else {
            return Ok(());
        };
    let projection = projection
        .ok_or_else(|| StoreError::corrupt("Artifact reference backfill Root terminal digest"))?;
    let terminal_sequence = i64::try_from(event.sequence().get())
        .map_err(|_| StoreError::corrupt("Artifact reference backfill Root terminal sequence"))?;
    let matches: Option<bool> = query_scalar(
        "SELECT disposition_kind='terminal' AND lifecycle_after_revision=$4::text::numeric
                AND lifecycle_after_bytes=$5 AND journal_event_id=$6 AND journal_recorded_at=$7
                AND journal_digest=$8 AND compound_digest=$9
         FROM stateknot.root_graph_barriers
         WHERE tenant_id=$1 AND run_id=$2 AND journal_sequence=$3",
    )
    .bind(tenant.as_str())
    .bind(*run_id.as_uuid())
    .bind(terminal_sequence)
    .bind(run.lifecycle().revision().to_string())
    .bind(lifecycle_bytes)
    .bind(*event.event_id().as_uuid())
    .bind(to_database_time(event.recorded_at())?)
    .bind(event.digest().as_bytes())
    .bind(projection.as_bytes())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|source| StoreError::database(OPERATION, source))?;
    if event.payload().kind().as_str() != root_graph_barriers::EVENT_KIND || matches != Some(true) {
        return Err(StoreError::corrupt(
            "Artifact reference backfill Root terminal anchor",
        ));
    }
    Ok(())
}

async fn verified_model_record(
    transaction: &mut Transaction<'_, Postgres>,
    tenant: &TenantId,
    run_id: RunId,
    id: InvocationId,
    revision: ModelInvocationRevision,
) -> Result<stateknot_core::ModelInvocation, StoreError> {
    let row = query_as::<_, ModelInvocationRow>(SELECT_MODEL_INVOCATION)
        .bind(tenant.as_str())
        .bind(*run_id.as_uuid())
        .bind(*id.as_uuid())
        .fetch_optional(&mut **transaction)
        .await
        .map_err(|source| StoreError::database(OPERATION, source))?
        .ok_or_else(|| StoreError::corrupt("Artifact reference backfill Model intent"))?;
    let intent = decode_model_invocation_intent(&row)?;
    if intent.tenant_id() != tenant || intent.run_id() != run_id || intent.invocation_id() != id {
        return Err(StoreError::corrupt(
            "Artifact reference backfill Model scope",
        ));
    }
    let current = nonnegative_model_invocation_revision(row.current_revision)?;
    if revision > current {
        return Err(StoreError::corrupt(
            "Artifact reference backfill Model revision",
        ));
    }
    let record =
        load_model_invocation_revision_row(transaction, tenant, run_id, id, revision).await?;
    let invocation = decode_model_invocation_revision(record, &intent)?;
    if revision == current {
        validate_model_invocation_current_projection(&row, &invocation)?;
    }
    let mut verifier = if revision == ModelInvocationRevision::INITIAL {
        ModelInvocationHistoryVerifier::new()
    } else {
        let before = ModelInvocationRevision::new(revision.get() - 1)
            .map_err(|_| StoreError::corrupt("Artifact reference backfill Model predecessor"))?;
        let predecessor =
            load_model_invocation_revision_row(transaction, tenant, run_id, id, before).await?;
        let predecessor = decode_model_invocation_revision(predecessor, &intent)?;
        verify_model_invocation_anchor(transaction, &predecessor).await?;
        ModelInvocationHistoryVerifier::after(predecessor)
    };
    verifier
        .verify_next(&invocation)
        .map_err(|_| StoreError::corrupt("Artifact reference backfill Model transition"))?;
    verify_model_invocation_anchor(transaction, &invocation).await?;
    Ok(invocation)
}
