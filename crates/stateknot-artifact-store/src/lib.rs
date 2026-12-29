// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Integrity-checked private object persistence and resolution for `StateKnot` artifacts.

#![forbid(unsafe_code)]

mod archive;
mod config;
mod error;
mod publication_inventory;
mod registry;
mod s3;
mod store;

pub use archive::{
    S3ArchiveVerifier, S3ArchiveVersion, S3ArchivedArtifactBinding, VerifiedS3ArchiveRestoreInput,
    VerifiedS3ArchiveVersion, VerifiedS3ArtifactInventory,
};
pub use config::{ArtifactStoreOptions, RemoteArtifactOrigin};
pub use error::{ArtifactStoreError, ArtifactStoreErrorKind};
pub use publication_inventory::{
    S3ManagedPublication, S3PublicationInspector, S3PublicationVersion, S3PublicationVersionCursor,
    S3PublicationVersionPage, S3PublicationVersionStatus,
};
pub use registry::ArtifactRegistry;
pub use s3::{S3CompatibleBackendBuilder, S3ConditionalCopy};
pub use store::{
    AllowArtifactRead, ArtifactReadAuthorizationError, ArtifactReadAuthorizationRequest,
    ArtifactReadAuthorizer, ResolvedArtifact, StateKnotArtifactStore,
};
