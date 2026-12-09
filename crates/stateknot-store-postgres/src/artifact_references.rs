// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Records the typed Artifact references in durable Store owners.
//!
//! These facts preserve the reference as written, including foreign tenants and
//! references without a registry row. Opaque payloads and historical owners
//! without a projection provide no evidence of absence.

use std::collections::BTreeSet;

use sqlx_core::{query::query, transaction::Transaction};
use sqlx_postgres::Postgres;
use stateknot_core::{
    AgentAdmission, AgentResult, ArtifactRef, ContentPart, Digest, Instruction, InstructionContent,
    ModelInvocation, ModelInvocationState, ModelOutputItem, ModelRequest, ModelResponse, RunId,
    TenantId, ToolInvocation, ToolInvocationState,
};
use uuid::Uuid;

use crate::{StoreError, store::encode_artifact_ref};

const MAX_REFERENCES: usize = 1_048_576;
const OPERATION: &str = "record Artifact references";

struct Owner<'a> {
    tenant: &'a TenantId,
    run_id: RunId,
    kind: &'static str,
    id: Uuid,
    revision: &'a str,
    digest: Digest,
}

#[derive(Default)]
struct ArtifactReferences<'a> {
    // The tuple compares the raw tenant text, UUID, and SHA-256 in SQL order.
    items: BTreeSet<(&'a str, Uuid, Digest)>,
}

impl<'a> ArtifactReferences<'a> {
    fn add(&mut self, artifact: &'a ArtifactRef) -> Result<(), StoreError> {
        let identity = artifact.identity();
        let digest = Digest::sha256(encode_artifact_ref(artifact)?);
        self.items.insert((
            identity.tenant_id().as_str(),
            *identity.artifact_id().as_uuid(),
            digest,
        ));
        if self.items.len() > MAX_REFERENCES {
            return Err(StoreError::encoding("Artifact reference projection size"));
        }
        Ok(())
    }

    fn add_instructions(&mut self, instructions: &'a [Instruction]) -> Result<(), StoreError> {
        for instruction in instructions {
            if let InstructionContent::Artifact(artifact) = instruction.content() {
                self.add(artifact)?;
            }
        }
        Ok(())
    }

    fn add_content(&mut self, content: &'a ContentPart) -> Result<(), StoreError> {
        if let ContentPart::Artifact(artifact) = content {
            self.add(artifact)?;
        }
        Ok(())
    }

    fn add_response(&mut self, response: &'a ModelResponse) -> Result<(), StoreError> {
        for content in response
            .output()
            .iter()
            .filter_map(ModelOutputItem::as_content)
        {
            self.add_content(content)?;
        }
        Ok(())
    }

    fn add_request(&mut self, request: &'a ModelRequest) -> Result<(), StoreError> {
        self.add_instructions(request.instructions())?;
        for message in request.messages() {
            for part in message.parts() {
                self.add_content(part)?;
            }
        }
        for turn in request.transcript() {
            self.add_response(turn.response())?;
            for outcome in turn.outcomes() {
                if let Some(result) = outcome.result() {
                    for artifact in result.artifacts().iter() {
                        self.add(artifact)?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn record(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        owner: Owner<'_>,
    ) -> Result<(), StoreError> {
        let count = self.items.len();
        let mut tenants = Vec::with_capacity(count);
        let mut ids = Vec::with_capacity(count);
        let mut digests = Vec::with_capacity(count);
        for (tenant, id, digest) in &self.items {
            tenants.push(*tenant);
            ids.push(*id);
            digests.push(digest.as_bytes());
        }
        query("SELECT stateknot.record_artifact_references($1,$2,$3,$4,$5,$6,$7,$8,$9)")
            .bind(owner.tenant.as_str())
            .bind(*owner.run_id.as_uuid())
            .bind(owner.kind)
            .bind(owner.id)
            .bind(owner.revision)
            .bind(owner.digest.as_bytes())
            .bind(tenants)
            .bind(ids)
            .bind(digests)
            .execute(&mut **transaction)
            .await
            .map_err(|source| StoreError::database(OPERATION, source))?;
        Ok(())
    }
}

pub(crate) async fn record_agent_admission(
    transaction: &mut Transaction<'_, Postgres>,
    admission: &AgentAdmission,
) -> Result<(), StoreError> {
    let intent = admission.intent();
    let provenance = intent.provenance();
    let mut references = ArtifactReferences::default();
    references.add_instructions(intent.descriptor().instructions().as_slice())?;
    references
        .record(
            transaction,
            Owner {
                tenant: provenance.tenant_id(),
                run_id: provenance.run_id(),
                kind: "agent_admission",
                id: *provenance.run_id().as_uuid(),
                revision: "0",
                digest: admission.digest(),
            },
        )
        .await
}

pub(crate) async fn record_model_intent(
    transaction: &mut Transaction<'_, Postgres>,
    invocation: &ModelInvocation,
) -> Result<(), StoreError> {
    let intent = invocation.intent();
    let mut references = ArtifactReferences::default();
    references.add_request(intent.request())?;
    references
        .record(
            transaction,
            Owner {
                tenant: intent.tenant_id(),
                run_id: intent.run_id(),
                kind: "model_intent",
                id: *intent.invocation_id().as_uuid(),
                revision: "0",
                digest: intent.intent_digest(),
            },
        )
        .await
}

pub(crate) async fn record_model_result(
    transaction: &mut Transaction<'_, Postgres>,
    invocation: &ModelInvocation,
) -> Result<(), StoreError> {
    let ModelInvocationState::Committed { response } = invocation.state() else {
        return Ok(());
    };
    let intent = invocation.intent();
    let mut references = ArtifactReferences::default();
    references.add_response(response)?;
    references
        .record(
            transaction,
            Owner {
                tenant: intent.tenant_id(),
                run_id: intent.run_id(),
                kind: "model_result",
                id: *intent.invocation_id().as_uuid(),
                revision: &invocation.revision().get().to_string(),
                digest: invocation.digest(),
            },
        )
        .await
}

pub(crate) async fn record_tool_result(
    transaction: &mut Transaction<'_, Postgres>,
    invocation: &ToolInvocation,
) -> Result<(), StoreError> {
    let ToolInvocationState::Committed { result } = invocation.state() else {
        return Ok(());
    };
    let intent = invocation.intent();
    let mut references = ArtifactReferences::default();
    for artifact in result.artifacts().iter() {
        references.add(artifact)?;
    }
    references
        .record(
            transaction,
            Owner {
                tenant: intent.tenant_id(),
                run_id: intent.run_id(),
                kind: "tool_result",
                id: *intent.invocation_id().as_uuid(),
                revision: &invocation.revision().get().to_string(),
                digest: invocation.digest(),
            },
        )
        .await
}

pub(crate) async fn record_run_succeeded(
    transaction: &mut Transaction<'_, Postgres>,
    tenant: &TenantId,
    run_id: RunId,
    revision: &str,
    lifecycle_bytes: &[u8],
    result: &AgentResult,
) -> Result<(), StoreError> {
    let mut references = ArtifactReferences::default();
    for artifact in result.artifacts().iter() {
        references.add(artifact)?;
    }
    references
        .record(
            transaction,
            Owner {
                tenant,
                run_id,
                kind: "run_succeeded",
                id: *run_id.as_uuid(),
                revision,
                digest: Digest::sha256(lifecycle_bytes),
            },
        )
        .await
}
