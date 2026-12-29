// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::fmt;

use serde_json::{Value, json};
use stateknot_core::{ArtifactId, Digest, Timestamp};
use stateknot_store_postgres::{
    RetiredRunArtifactInventory, RetiredRunBackupEvidence, VerifiedRetiredRunArtifactInventory,
};

use crate::{ArtifactStoreError, ArtifactStoreErrorKind, error::classified};

use super::{S3ArchiveVerifier, S3VersionLocator, now};

const MAX_INVENTORY_OBJECTS: usize = RetiredRunArtifactInventory::MAX_OBJECTS as usize;
const MAX_ARCHIVE_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
const MAX_BACKUP_EVIDENCE_BYTES: usize = 16 * 1024;

/// The exact locked S3 version assigned to an Artifact in a trusted manifest.
#[derive(Clone, Eq, PartialEq)]
pub struct S3ArchivedArtifactBinding {
    artifact_id: ArtifactId,
    locator: S3VersionLocator,
}

impl S3ArchivedArtifactBinding {
    /// Binds an Artifact identity to a canonical key and a non-null version.
    ///
    /// Authenticate the manifest containing this binding before verification.
    ///
    /// # Errors
    /// Rejects an invalid object key or a missing, null, or invalid version.
    pub fn new(
        artifact_id: ArtifactId,
        key: &str,
        version_id: &str,
    ) -> Result<Self, ArtifactStoreError> {
        Ok(Self {
            artifact_id,
            locator: S3VersionLocator::new(key, version_id)?,
        })
    }

    /// Returns the Artifact identity in the source inventory.
    #[must_use]
    pub const fn artifact_id(&self) -> ArtifactId {
        self.artifact_id
    }

    /// Returns the canonical archive object key.
    #[must_use]
    pub fn key(&self) -> &str {
        self.locator.key.as_ref()
    }

    /// Returns the exact, opaque S3 object version.
    #[must_use]
    pub fn version_id(&self) -> &str {
        &self.locator.version_id
    }
}

impl fmt::Debug for S3ArchivedArtifactBinding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3ArchivedArtifactBinding")
            .field("locator", &"<redacted>")
            .finish_non_exhaustive()
    }
}

/// Evidence that every bound Artifact version matched one trusted Run inventory.
pub struct VerifiedS3ArtifactInventory<'a> {
    inventory: &'a RetiredRunArtifactInventory,
    bindings: &'a [S3ArchivedArtifactBinding],
    bucket: Box<str>,
    expected_bucket_owner: Box<str>,
    kms_key_arn: Box<str>,
    retain_at_least_until: Timestamp,
    observation: InventoryObservation,
}

impl<'a> VerifiedS3ArtifactInventory<'a> {
    /// Returns the exact source inventory checked by this operation.
    #[must_use]
    pub const fn inventory(&self) -> &'a RetiredRunArtifactInventory {
        self.inventory
    }

    /// Returns the exact authenticated bindings passed to the verifier.
    #[must_use]
    pub const fn bindings(&self) -> &'a [S3ArchivedArtifactBinding] {
        self.bindings
    }

    /// Returns the archive bucket for all bound versions.
    #[must_use]
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Returns the bucket owner bound into the signed requests.
    #[must_use]
    pub fn expected_bucket_owner(&self) -> &str {
        &self.expected_bucket_owner
    }

    /// Returns the server-side encryption key required for all bound versions.
    #[must_use]
    pub fn kms_key_arn(&self) -> &str {
        &self.kms_key_arn
    }

    /// Returns the total number of content bytes verified.
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.observation.total_bytes
    }

    /// Returns the earliest observed compliance deadline, if any objects existed.
    #[must_use]
    pub const fn retain_until(&self) -> Option<Timestamp> {
        self.observation.retain_until
    }

    /// Returns the required deadline supplied by the caller.
    #[must_use]
    pub const fn retain_at_least_until(&self) -> Timestamp {
        self.retain_at_least_until
    }

    /// Returns the verifier's UTC observation after the complete check.
    #[must_use]
    pub const fn verified_at(&self) -> Timestamp {
        self.observation.verified_at
    }

    /// Prepares the Artifact archive receipt proof for the matching native backup.
    ///
    /// The trusted workflow supplies the exact authenticated manifest and Run
    /// evidence used to verify and restore the native dump. That manifest must
    /// bind the dump, the source inventory, and each verified Artifact version.
    /// The manifest and Run evidence are limited to 16 MiB and 16 KiB respectively.
    ///
    /// # Errors
    /// Rejects oversized, empty or invalid evidence, or a mismatch between the
    /// authenticated Run evidence, the restored inventory and this verification.
    pub fn archive_receipt_proof(
        &self,
        restored: &VerifiedRetiredRunArtifactInventory<'_>,
        authenticated_manifest_bytes: &[u8],
        authenticated_backup_evidence_bytes: &[u8],
    ) -> Result<Value, ArtifactStoreError> {
        if authenticated_manifest_bytes.len() > MAX_ARCHIVE_MANIFEST_BYTES
            || authenticated_backup_evidence_bytes.len() > MAX_BACKUP_EVIDENCE_BYTES
        {
            return Err(classified(ArtifactStoreErrorKind::PolicyDenied));
        }
        if authenticated_manifest_bytes
            .iter()
            .all(u8::is_ascii_whitespace)
            || restored.inventory() != self.inventory()
        {
            return Err(classified(ArtifactStoreErrorKind::Integrity));
        }
        let backup: RetiredRunBackupEvidence =
            serde_json::from_slice(authenticated_backup_evidence_bytes)
                .map_err(|_| classified(ArtifactStoreErrorKind::Integrity))?;
        if &backup != self.inventory().backup_evidence() {
            return Err(classified(ArtifactStoreErrorKind::Integrity));
        }

        let inventory_bytes = serde_json_canonicalizer::to_vec(self.inventory())
            .map_err(|_| classified(ArtifactStoreErrorKind::Integrity))?;
        let objects: Vec<_> = self
            .inventory()
            .objects()
            .iter()
            .zip(self.bindings())
            .map(|(object, binding)| {
                json!({
                    "artifact_id": object.artifact_id(),
                    "byte_length": object.byte_length(),
                    "content_sha256": object.content_digest(),
                    "registration_sha256": object.registration_digest(),
                    "key": binding.key(),
                    "version_id": binding.version_id(),
                })
            })
            .collect();

        Ok(json!({
            "manifest_sha256": Digest::sha256(authenticated_manifest_bytes),
            "backup_evidence_sha256": Digest::sha256(authenticated_backup_evidence_bytes),
            "inventory_sha256": Digest::sha256(inventory_bytes),
            "bucket": self.bucket(),
            "bucket_owner": self.expected_bucket_owner(),
            "kms_key_arn": self.kms_key_arn(),
            "verified_at": self.verified_at(),
            "retention_required_until": self.retain_at_least_until(),
            "retain_until": self.retain_until(),
            "total_bytes": self.total_bytes(),
            "objects": objects,
        }))
    }
}

impl fmt::Debug for VerifiedS3ArtifactInventory<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VerifiedS3ArtifactInventory")
            .field("objects", &self.bindings.len())
            .field("total_bytes", &self.total_bytes())
            .field("retain_until", &self.retain_until())
            .field("verified_at", &self.verified_at())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) struct InventoryObservation {
    total_bytes: u64,
    retain_until: Option<Timestamp>,
    verified_at: Timestamp,
}

impl S3ArchiveVerifier {
    /// Checks every S3 version bound to the trusted retired Run inventory.
    ///
    /// Authenticate the bindings before calling this method. They must identify
    /// every Artifact exactly once, in Artifact ID order. The verifier byte
    /// budget and timeout cover the entire operation, with a hard maximum of
    /// 4,096 objects. All bindings and the aggregate length are checked before
    /// any object read. Zero-byte objects still require an exact version,
    /// compliance lock and SHA-256.
    ///
    /// # Errors
    /// Rejects mismatched inventories, exceeded budgets, unavailable objects,
    /// invalid retention or provider identity, and content mismatches.
    pub async fn verify_artifact_inventory<'a>(
        &self,
        inventory: &'a RetiredRunArtifactInventory,
        bindings: &'a [S3ArchivedArtifactBinding],
        retain_at_least_until: Timestamp,
    ) -> Result<VerifiedS3ArtifactInventory<'a>, ArtifactStoreError> {
        if !inventory.is_supported_format() {
            return Err(classified(ArtifactStoreErrorKind::Integrity));
        }
        let expected_bucket_owner = self.expected_bucket_owner()?;
        let objects = inventory.objects().iter().map(|object| {
            (
                object.artifact_id(),
                object.byte_length(),
                object.content_digest(),
            )
        });
        let observation = self
            .verify_locked_artifacts(objects, bindings, retain_at_least_until)
            .await?;
        Ok(VerifiedS3ArtifactInventory {
            inventory,
            bindings,
            bucket: self.bucket.clone(),
            expected_bucket_owner: expected_bucket_owner.into(),
            kms_key_arn: self.expected_kms_key.clone(),
            retain_at_least_until,
            observation,
        })
    }

    pub(super) async fn verify_locked_artifacts(
        &self,
        objects: impl ExactSizeIterator<Item = (ArtifactId, u64, Digest)> + Clone,
        bindings: &[S3ArchivedArtifactBinding],
        retain_at_least_until: Timestamp,
    ) -> Result<InventoryObservation, ArtifactStoreError> {
        if objects.len() > MAX_INVENTORY_OBJECTS || bindings.len() > MAX_INVENTORY_OBJECTS {
            return Err(classified(ArtifactStoreErrorKind::PolicyDenied));
        }
        if objects.len() != bindings.len() {
            return Err(classified(ArtifactStoreErrorKind::Integrity));
        }

        let deadline = tokio::time::Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| classified(ArtifactStoreErrorKind::Configuration))?;
        tokio::time::timeout_at(deadline, async {
            if retain_at_least_until <= now()? {
                return Err(classified(ArtifactStoreErrorKind::PolicyDenied));
            }
            let mut total_bytes = 0_u64;
            let mut previous_id = None;
            for ((artifact_id, length, _), binding) in objects.clone().zip(bindings) {
                if artifact_id != binding.artifact_id
                    || previous_id.is_some_and(|previous| previous >= artifact_id)
                {
                    return Err(classified(ArtifactStoreErrorKind::Integrity));
                }
                previous_id = Some(artifact_id);
                total_bytes = total_bytes
                    .checked_add(length)
                    .filter(|total| *total <= self.maximum_bytes.get())
                    .ok_or_else(|| classified(ArtifactStoreErrorKind::PolicyDenied))?;
            }
            let mut retain_until: Option<Timestamp> = None;
            for ((_, length, digest), binding) in objects.zip(bindings) {
                let observed = self
                    .read_locked_object(
                        &binding.locator,
                        length,
                        digest,
                        retain_at_least_until,
                        None,
                    )
                    .await?;
                retain_until = Some(retain_until.map_or(observed.retain_until, |earliest| {
                    earliest.min(observed.retain_until)
                }));
            }
            let verified_at = now()?;
            if retain_at_least_until <= verified_at {
                return Err(classified(ArtifactStoreErrorKind::PolicyDenied));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(classified(ArtifactStoreErrorKind::Unavailable));
            }
            Ok(InventoryObservation {
                total_bytes,
                retain_until,
                verified_at,
            })
        })
        .await
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?
    }
}
