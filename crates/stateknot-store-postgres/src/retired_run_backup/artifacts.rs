// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU32,
};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, SeqAccess, Visitor},
};
use sqlx_core::{query_scalar::query_scalar, transaction::Transaction};
use sqlx_postgres::Postgres;
use stateknot_core::{ArtifactId, ArtifactIdentity, ByteCount, Digest};
use uuid::Uuid;

use super::{
    PostgresStore, RetiredRunBackupEvidence, RetiredRunBackupSnapshot, StoreError,
    load_artifact_record, verify_backup_in_snapshot,
};
use crate::StoredArtifact;

const FORMAT_VERSION: u8 = 1;
const OPERATION: &str = "retired Run artifact inventory";
const REGISTRATION_DOMAIN: &[u8] = b"stateknot-retired-run-artifact-registration-v1\0";

/// The registered provenance inventory and same-tenant parents in one backup snapshot.
///
/// Keep this evidence with the authenticated native dump manifest and its
/// mapping from Artifact IDs to separately retained object versions. Source
/// locators are bound by a digest and are omitted from serialized evidence.
/// The inventory describes this snapshot's registry scope. Application-defined
/// references and other Runs' use of these artifacts require separate evidence.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredRunArtifactInventory {
    format_version: u8,
    backup: RetiredRunBackupEvidence,
    #[serde(deserialize_with = "deserialize_inventory_objects")]
    objects: Box<[RetiredRunArtifactObject]>,
}

impl RetiredRunArtifactInventory {
    /// Maximum unique Artifact IDs across the provenance roots and all parents.
    pub const MAX_OBJECTS: u32 = 4096;

    /// Reports whether this reader understands the encoded inventory version.
    #[must_use]
    pub const fn is_supported_format(&self) -> bool {
        self.format_version == FORMAT_VERSION
    }

    /// Returns the exact Run evidence observed in the same snapshot.
    #[must_use]
    pub const fn backup_evidence(&self) -> &RetiredRunBackupEvidence {
        &self.backup
    }

    /// Returns unique objects in Artifact ID order, including same-tenant parents.
    #[must_use]
    pub const fn objects(&self) -> &[RetiredRunArtifactObject] {
        &self.objects
    }
}

/// Evidence returned after comparing the authentic source inventory with a restored database.
#[derive(Debug)]
pub struct VerifiedRetiredRunArtifactInventory<'a> {
    inventory: &'a RetiredRunArtifactInventory,
}

impl<'a> VerifiedRetiredRunArtifactInventory<'a> {
    /// Returns the exact source inventory matched in the restored snapshot.
    #[must_use]
    pub const fn inventory(&self) -> &'a RetiredRunArtifactInventory {
        self.inventory
    }
}

/// The expected body and the registry commitment for a tenant-qualified Artifact ID.
///
/// The containing inventory supplies the tenant. The body may be empty.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredRunArtifactObject {
    artifact_id: ArtifactId,
    byte_length: ByteCount,
    content_digest: Digest,
    registration_digest: Digest,
}

impl RetiredRunArtifactObject {
    /// Returns the Artifact ID within the inventory's tenant.
    #[must_use]
    pub const fn artifact_id(&self) -> ArtifactId {
        self.artifact_id
    }

    /// Returns the expected byte length of the complete object.
    #[must_use]
    pub const fn byte_length(&self) -> u64 {
        self.byte_length.get()
    }

    /// Returns the expected SHA-256 digest of the complete object.
    #[must_use]
    pub const fn content_digest(&self) -> Digest {
        self.content_digest
    }

    /// Returns the digest of the exact source registry record and private locator.
    #[must_use]
    pub const fn registration_digest(&self) -> Digest {
        self.registration_digest
    }
}

fn deserialize_inventory_objects<'de, D>(
    deserializer: D,
) -> Result<Box<[RetiredRunArtifactObject]>, D::Error>
where
    D: Deserializer<'de>,
{
    struct InventoryVisitor;

    impl<'de> Visitor<'de> for InventoryVisitor {
        type Value = Box<[RetiredRunArtifactObject]>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                formatter,
                "at most {} Artifact records",
                RetiredRunArtifactInventory::MAX_OBJECTS
            )
        }

        fn visit_seq<S>(self, mut sequence: S) -> Result<Self::Value, S::Error>
        where
            S: SeqAccess<'de>,
        {
            let limit = usize::try_from(RetiredRunArtifactInventory::MAX_OBJECTS)
                .expect("inventory limit fits usize");
            let mut objects = Vec::with_capacity(sequence.size_hint().unwrap_or(0).min(limit));
            while let Some(object) = sequence.next_element()? {
                if objects.len() == limit {
                    return Err(de::Error::invalid_length(limit + 1, &self));
                }
                objects.push(object);
            }
            Ok(objects.into_boxed_slice())
        }
    }

    deserializer.deserialize_seq(InventoryVisitor)
}

impl RetiredRunBackupSnapshot<'_> {
    /// Reads the bounded Artifact inventory from this same exported database snapshot.
    ///
    /// Save the result with the authenticated dump manifest. Parents are read
    /// within the same tenant, including parents whose provenance is another Run.
    /// # Errors
    /// Returns a database or registry integrity error, or a record-limit error
    /// when the closure exceeds `maximum_objects` or the profile ceiling.
    pub async fn artifact_inventory(
        &mut self,
        maximum_objects: NonZeroU32,
    ) -> Result<RetiredRunArtifactInventory, StoreError> {
        let objects =
            observe_objects(&mut self.transaction, &self.evidence, maximum_objects).await?;
        Ok(RetiredRunArtifactInventory {
            format_version: FORMAT_VERSION,
            backup: self.evidence.clone(),
            objects,
        })
    }
}

impl PostgresStore {
    /// Compares the Run and Artifact registry in one isolated restored snapshot.
    ///
    /// Supply the source inventory from the authenticated dump manifest. A
    /// successful comparison verifies registry evidence. Verify the separately
    /// retained object versions before relying on their availability.
    /// # Errors
    /// Returns a mismatch when the Run history or registry differs, an integrity
    /// error when a record cannot be trusted, or a database or limit error.
    pub async fn verify_retired_run_artifact_inventory(
        &self,
        expected: &RetiredRunArtifactInventory,
        maximum_records: NonZeroU32,
        maximum_objects: NonZeroU32,
    ) -> Result<(), StoreError> {
        let limit = object_limit(maximum_objects)?;
        if !expected.is_supported_format() {
            return Err(StoreError::RetiredRunBackupMismatch);
        }
        if expected.objects.len() > limit {
            return Err(StoreError::RetiredRunBackupLimit);
        }
        expected.backup.require_current_format()?;
        let mut transaction = self.begin_repeatable_read(OPERATION).await?;
        verify_backup_in_snapshot(&mut transaction, &expected.backup, maximum_records).await?;
        let objects = observe_objects(&mut transaction, &expected.backup, maximum_objects).await?;
        if objects != expected.objects {
            return Err(StoreError::RetiredRunBackupMismatch);
        }
        transaction
            .commit()
            .await
            .map_err(|source| StoreError::database(OPERATION, source))
    }

    /// Verifies the retired Run and Artifact registry and returns matching restore evidence.
    ///
    /// Connect to the isolated database restored from the verified native dump
    /// and supply the inventory from that dump's authenticated manifest.
    ///
    /// # Errors
    /// Returns the same verification errors as
    /// [`Self::verify_retired_run_artifact_inventory`].
    pub async fn verify_retired_run_artifact_inventory_evidence<'a>(
        &self,
        expected: &'a RetiredRunArtifactInventory,
        maximum_records: NonZeroU32,
        maximum_objects: NonZeroU32,
    ) -> Result<VerifiedRetiredRunArtifactInventory<'a>, StoreError> {
        self.verify_retired_run_artifact_inventory(expected, maximum_records, maximum_objects)
            .await?;
        Ok(VerifiedRetiredRunArtifactInventory {
            inventory: expected,
        })
    }
}

fn object_limit(maximum_objects: NonZeroU32) -> Result<usize, StoreError> {
    if maximum_objects.get() > RetiredRunArtifactInventory::MAX_OBJECTS {
        return Err(StoreError::RetiredRunBackupLimit);
    }
    usize::try_from(maximum_objects.get()).map_err(|_| StoreError::RetiredRunBackupLimit)
}

enum Visit {
    Enter(ArtifactId),
    Exit(RetiredRunArtifactObject),
}

async fn observe_objects(
    transaction: &mut Transaction<'_, Postgres>,
    backup: &RetiredRunBackupEvidence,
    maximum_objects: NonZeroU32,
) -> Result<Box<[RetiredRunArtifactObject]>, StoreError> {
    let limit = object_limit(maximum_objects)?;
    let roots = query_scalar::<_, Uuid>(
        "SELECT artifact_id FROM stateknot.artifacts
         WHERE tenant_id = $1 AND provenance_run_id = $2
         ORDER BY provenance_event_id, artifact_id LIMIT $3",
    )
    .bind(backup.tenant_id().as_str())
    .bind(*backup.run_id().as_uuid())
    .bind(i64::from(maximum_objects.get()) + 1)
    .fetch_all(&mut **transaction)
    .await
    .map_err(|source| StoreError::database(OPERATION, source))?;
    if roots.len() > limit {
        return Err(StoreError::RetiredRunBackupLimit);
    }
    let mut pending = roots
        .into_iter()
        .rev()
        .map(|id| {
            ArtifactId::from_uuid(id)
                .map(Visit::Enter)
                .map_err(|_| StoreError::corrupt("artifact inventory identifier"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut active = BTreeSet::new();
    let mut verified = BTreeMap::new();
    while let Some(visit) = pending.pop() {
        match visit {
            Visit::Enter(id) if !verified.contains_key(&id) => {
                if !active.insert(id) {
                    return Err(StoreError::corrupt("artifact inventory lineage cycle"));
                }
                if active.len() + verified.len() > limit {
                    return Err(StoreError::RetiredRunBackupLimit);
                }
                let identity = ArtifactIdentity::new(backup.tenant_id().clone(), id);
                let stored = load_artifact_record(transaction, &identity)
                    .await?
                    .ok_or_else(|| StoreError::corrupt("artifact inventory record missing"))?;
                pending.push(Visit::Exit(inventory_object(&stored)?));
                pending.extend(
                    stored
                        .artifact()
                        .parents()
                        .as_slice()
                        .iter()
                        .rev()
                        .copied()
                        .map(Visit::Enter),
                );
            }
            Visit::Enter(_) => {}
            Visit::Exit(object) => {
                active.remove(&object.artifact_id);
                verified.insert(object.artifact_id, object);
            }
        }
    }
    Ok(verified.into_values().collect())
}

fn inventory_object(stored: &StoredArtifact) -> Result<RetiredRunArtifactObject, StoreError> {
    let artifact = stored.artifact();
    let locator = stored.locator();
    let registration = serde_json_canonicalizer::to_vec(&(
        artifact,
        stored.registration().registration_key(),
        stored.registered_at(),
        locator.storage_namespace(),
        locator.object_key(),
        locator.object_version(),
        locator.object_etag(),
    ))
    .map_err(|_| StoreError::encoding(OPERATION))?;
    let mut bound = Vec::from(REGISTRATION_DOMAIN);
    bound.extend(registration);
    Ok(RetiredRunArtifactObject {
        artifact_id: artifact.identity().artifact_id(),
        byte_length: artifact.representation().byte_length(),
        content_digest: artifact.representation().digest(),
        registration_digest: Digest::sha256(&bound),
    })
}
