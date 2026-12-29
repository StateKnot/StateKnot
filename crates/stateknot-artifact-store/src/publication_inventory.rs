// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Read-only native S3 version evidence for an exact managed publication key.

use std::{fmt, time::Duration};

use futures_util::StreamExt as _;
use object_store::{
    aws::AmazonS3,
    path::Path,
    signer::{SignedUrlOptions, Signer as _},
};
use reqwest::{
    Client, Method, Response, StatusCode,
    header::{
        CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, HeaderValue, RANGE, TRANSFER_ENCODING,
    },
};
use serde::{Deserialize, Serialize};
use stateknot_core::{ArtifactId, Digest, TenantId};
use stateknot_store_postgres::ArtifactStorageLocator;
use uuid::{Uuid, Variant};

use crate::{
    ArtifactStoreError, ArtifactStoreErrorKind,
    archive::{
        OWNER_HEADER, SIGNATURE_LIFETIME, archive_http_client_builder, header, native_s3_owner,
        native_s3_signer, verify_bytes,
    },
    error::classified,
    store::hex_digest,
};

mod xml;

const PAGE_SIZE: usize = 64;
const MAX_PAGE_BYTES: usize = 512 * 1024;
const MAX_ERROR_BYTES: usize = 16 * 1024;
const VERSION_HEADER: &str = "x-amz-version-id";
const DELETE_MARKER_HEADER: &str = "x-amz-delete-marker";

/// The private coordinates of one managed Artifact publication generation.
#[derive(Clone, Eq, PartialEq)]
pub struct S3ManagedPublication {
    storage_namespace: Box<str>,
    key: Path,
}

impl S3ManagedPublication {
    /// Validates the storage coordinates of a generation supplied by the trusted
    /// `PostgreSQL` sweep query.
    ///
    /// The caller must establish retirement with the sweep operation and supply
    /// the fields from the same record.
    ///
    /// # Errors
    ///
    /// Returns a configuration error on a malformed namespace, non-v7 generation
    /// or key that differs from the canonical tenant, Artifact and generation key.
    pub fn new(
        storage_namespace: &str,
        tenant: &TenantId,
        artifact_id: ArtifactId,
        generation: Uuid,
        object_key: &str,
    ) -> Result<Self, ArtifactStoreError> {
        let tenant_hash = hex_digest(Digest::sha256(tenant.as_str()));
        let expected_key =
            format!("stateknot/artifacts/v2/{tenant_hash}/{artifact_id}/{generation}");
        if !valid_namespace(storage_namespace)
            || generation.get_version_num() != 7
            || generation.get_variant() != Variant::RFC4122
            || object_key != expected_key
        {
            return Err(classified(ArtifactStoreErrorKind::Configuration));
        }
        let key = Path::parse(object_key)
            .map_err(|_| classified(ArtifactStoreErrorKind::Configuration))?;
        Ok(Self {
            storage_namespace: storage_namespace.into(),
            key,
        })
    }

    /// Returns the deployment-owned storage namespace.
    #[must_use]
    pub fn storage_namespace(&self) -> &str {
        &self.storage_namespace
    }

    /// Returns the exact managed key within the configured bucket.
    #[must_use]
    pub fn object_key(&self) -> &str {
        self.key.as_ref()
    }
}

impl fmt::Debug for S3ManagedPublication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3ManagedPublication")
            .finish_non_exhaustive()
    }
}

/// A native S3 page continuation bound to a backend and managed publication.
/// Keep the serialized value in a private, trusted maintenance checkpoint.
#[derive(Clone, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct S3PublicationVersionCursor {
    scope: Digest,
    key_marker: Box<str>,
    version_marker: Box<str>,
}

impl fmt::Debug for S3PublicationVersionCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3PublicationVersionCursor")
            .finish_non_exhaustive()
    }
}

/// An exact object version found at the requested managed key.
#[derive(Clone, Eq, PartialEq)]
pub struct S3PublicationVersion {
    version_id: Box<str>,
    byte_length: u64,
}

impl S3PublicationVersion {
    /// Returns the exact opaque provider version.
    #[must_use]
    pub fn version_id(&self) -> &str {
        &self.version_id
    }

    /// Returns the reported size in bytes, including zero for an empty object.
    #[must_use]
    pub const fn byte_length(&self) -> u64 {
        self.byte_length
    }
}

impl fmt::Debug for S3PublicationVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3PublicationVersion")
            .field("byte_length", &self.byte_length)
            .finish_non_exhaustive()
    }
}

/// A bounded page of exact managed versions and the provider continuation.
#[derive(Debug)]
pub struct S3PublicationVersionPage {
    versions: Vec<S3PublicationVersion>,
    next_cursor: Option<S3PublicationVersionCursor>,
}

impl S3PublicationVersionPage {
    /// Returns the exact object versions found on this page.
    #[must_use]
    pub fn versions(&self) -> &[S3PublicationVersion] {
        &self.versions
    }

    /// Returns the next page cursor if the provider truncated this result.
    #[must_use]
    pub const fn next_cursor(&self) -> Option<&S3PublicationVersionCursor> {
        self.next_cursor.as_ref()
    }
}

/// The successful result of a native S3 exact-version observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum S3PublicationVersionStatus {
    /// Native S3 confirmed the requested object version.
    Present,
    /// Native S3 reported an explicit `NoSuchVersion` for the exact request.
    NoSuchVersion,
}

/// A read-only native S3 client bound to one managed storage namespace and bucket.
///
/// Use a separate trusted inspection job and a short-lived STS credential scoped
/// to the managed object prefix. Publication and archive credentials serve their
/// own workflows. The inspector uses verified TLS, disables redirection and
/// sends the expected bucket owner with each signed request.
pub struct S3PublicationInspector {
    signer: AmazonS3,
    client: Client,
    storage_namespace: Box<str>,
    bucket: Box<str>,
    region: Box<str>,
    expected_owner: HeaderValue,
    timeout: Duration,
}

impl fmt::Debug for S3PublicationInspector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3PublicationInspector")
            .finish_non_exhaustive()
    }
}

impl S3PublicationInspector {
    /// Creates a fixed native S3 inspector for a deployment-owned namespace.
    ///
    /// Supply the bucket owner account ID and AWS region from trusted
    /// configuration and set the read-only STS session in the standard
    /// AWS access key, secret key, and session token environment variables.
    ///
    /// # Errors
    ///
    /// Returns a configuration error for an invalid authority, unavailable
    /// credentials or a timeout outside zero-exclusive through sixty seconds.
    pub fn from_env(
        storage_namespace: &str,
        bucket: &str,
        region: &str,
        expected_bucket_owner: &str,
        timeout: Duration,
    ) -> Result<Self, ArtifactStoreError> {
        if !valid_namespace(storage_namespace) || timeout.is_zero() || timeout > SIGNATURE_LIFETIME
        {
            return Err(classified(ArtifactStoreErrorKind::Configuration));
        }
        let expected_owner = native_s3_owner(bucket, region, expected_bucket_owner)?;
        let signer = native_s3_signer(bucket, region)?;
        let client = archive_http_client_builder()
            .https_only(true)
            .build()
            .map_err(|_| classified(ArtifactStoreErrorKind::Configuration))?;
        Ok(Self {
            signer,
            client,
            storage_namespace: storage_namespace.into(),
            bucket: bucket.into(),
            region: region.into(),
            expected_owner,
            timeout,
        })
    }

    /// Lists at most 64 provider entries for the exact managed publication key.
    ///
    /// Start with a missing cursor. Advance using each returned continuation even
    /// when a page contains zero exact object versions. Start a later pass from
    /// the beginning to discover versions written after an earlier observation.
    ///
    /// # Errors
    ///
    /// Returns an error on a crossed or malformed cursor, invalid response,
    /// authorization denial, timeout or unavailable provider.
    pub async fn list_versions(
        &self,
        publication: &S3ManagedPublication,
        cursor: Option<&S3PublicationVersionCursor>,
    ) -> Result<S3PublicationVersionPage, ArtifactStoreError> {
        let scope = self.scope(publication)?;
        let position = cursor
            .map(|cursor| {
                if cursor.scope != scope
                    || !valid_marker_key(&cursor.key_marker, publication.object_key())
                    || !valid_version_marker(&cursor.version_marker)
                {
                    return Err(classified(ArtifactStoreErrorKind::Configuration));
                }
                Ok((cursor.key_marker.as_ref(), cursor.version_marker.as_ref()))
            })
            .transpose()?;

        tokio::time::timeout(self.timeout, async {
            let page_size = PAGE_SIZE.to_string();
            let mut query = vec![
                ("versions", ""),
                ("prefix", publication.object_key()),
                ("max-keys", page_size.as_str()),
                ("encoding-type", "url"),
            ];
            if let Some((key_marker, version_marker)) = position {
                query.extend([
                    ("key-marker", key_marker),
                    ("version-id-marker", version_marker),
                ]);
            }
            let response = self
                .request(Method::GET, &Path::default(), &query, false)
                .await?;
            if response.status() != StatusCode::OK {
                return Err(provider_error(response.status()));
            }
            let body = bounded_xml(response, MAX_PAGE_BYTES).await?;
            let page =
                xml::parse_versions(&body, &self.bucket, publication.object_key(), position)?;
            Ok(S3PublicationVersionPage {
                versions: page
                    .versions
                    .into_iter()
                    .map(|version| S3PublicationVersion {
                        version_id: version.version_id.into_boxed_str(),
                        byte_length: version.byte_length,
                    })
                    .collect(),
                next_cursor: page.next.map(|(key, version)| S3PublicationVersionCursor {
                    scope,
                    key_marker: key.into_boxed_str(),
                    version_marker: version.into_boxed_str(),
                }),
            })
        })
        .await
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?
    }

    /// Observes the named version using a signed exact-version request.
    ///
    /// A generic HEAD 404 leads to a ranged GET with the same version selector.
    /// Only an explicit native S3 `NoSuchVersion` response yields the missing
    /// version result. A listing result does not replace this exact read.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid or ambiguous response, a rejected or
    /// mismatched version, authorization denial, timeout or unavailable provider.
    pub async fn observe_version(
        &self,
        publication: &S3ManagedPublication,
        version_id: &str,
    ) -> Result<S3PublicationVersionStatus, ArtifactStoreError> {
        self.scope(publication)?;
        if !valid_version_id(version_id) {
            return Err(classified(ArtifactStoreErrorKind::Configuration));
        }
        tokio::time::timeout(self.timeout, async {
            let query = [("versionId", version_id)];
            let response = self
                .request(Method::HEAD, &publication.key, &query, false)
                .await?;
            let status = response.status();
            if !matches!(status, StatusCode::OK | StatusCode::NOT_FOUND) {
                return Err(provider_error(status));
            }
            let returned_version = checked_version_header(&response, version_id)?;
            match status {
                StatusCode::OK if returned_version == Some(version_id) => {
                    return Ok(S3PublicationVersionStatus::Present);
                }
                StatusCode::NOT_FOUND => {}
                status => return Err(provider_error(status)),
            }
            let response = self
                .request(Method::GET, &publication.key, &query, true)
                .await?;
            if response.status() != StatusCode::NOT_FOUND {
                return Err(provider_error(response.status()));
            }
            checked_version_header(&response, version_id)?;
            let body = bounded_xml(response, MAX_ERROR_BYTES).await?;
            if xml::no_such_version(&body, publication.object_key(), version_id)? {
                return Ok(S3PublicationVersionStatus::NoSuchVersion);
            }
            Err(classified(ArtifactStoreErrorKind::Integrity))
        })
        .await
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?
    }

    /// Reads and verifies all bytes of one concrete managed publication version.
    ///
    /// Supply the length and SHA-256 from trusted evidence. The request signs
    /// the exact version and expected bucket owner. It requires a full response
    /// with an explicit matching length and hashes the streamed bytes within the
    /// configured inspection timeout.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid coordinates, a mismatched or incomplete
    /// response, denied access, timeout or provider failure.
    pub async fn verify_version_bytes(
        &self,
        publication: &S3ManagedPublication,
        version_id: &str,
        expected_length: u64,
        expected_digest: Digest,
    ) -> Result<(), ArtifactStoreError> {
        self.scope(publication)?;
        if !valid_version_id(version_id) {
            return Err(classified(ArtifactStoreErrorKind::Configuration));
        }
        tokio::time::timeout(self.timeout, async {
            let query = [("versionId", version_id)];
            let response = self
                .request(Method::GET, &publication.key, &query, false)
                .await?;
            if response.status() != StatusCode::OK {
                return Err(provider_error(response.status()));
            }
            let headers = response.headers();
            let length = header(headers, CONTENT_LENGTH.as_str())?
                .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
                .and_then(|value| value.parse::<u64>().ok());
            if checked_version_header(&response, version_id)? != Some(version_id)
                || length != Some(expected_length)
                || headers.contains_key(TRANSFER_ENCODING)
                || header(headers, CONTENT_ENCODING.as_str())?
                    .is_some_and(|value| !value.eq_ignore_ascii_case("identity"))
            {
                return Err(classified(ArtifactStoreErrorKind::Integrity));
            }
            verify_bytes(response, expected_length, expected_digest, None).await
        })
        .await
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?
    }

    fn scope(&self, publication: &S3ManagedPublication) -> Result<Digest, ArtifactStoreError> {
        if self.storage_namespace.as_ref() != publication.storage_namespace() {
            return Err(classified(ArtifactStoreErrorKind::Configuration));
        }
        let owner = self
            .expected_owner
            .to_str()
            .map_err(|_| classified(ArtifactStoreErrorKind::Configuration))?;
        Ok(Digest::sha256(format!(
            "stateknot.s3-publication-inventory.v1\0{}\0{}\0{}\0{owner}\0{}",
            self.storage_namespace,
            self.bucket,
            self.region,
            publication.object_key(),
        )))
    }

    async fn request(
        &self,
        method: Method,
        key: &Path,
        query: &[(&str, &str)],
        single_byte: bool,
    ) -> Result<Response, ArtifactStoreError> {
        let mut options = SignedUrlOptions::new()
            .with_query(query.iter().copied())
            .with_signed_header(OWNER_HEADER, self.expected_owner.clone());
        let range = HeaderValue::from_static("bytes=0-0");
        if single_byte {
            options = options.with_signed_header(RANGE, range.clone());
        }
        let url = self
            .signer
            .signed_url_opts(method.clone(), key, SIGNATURE_LIFETIME, &options)
            .await
            .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
        let mut request = self
            .client
            .request(method, url)
            .header(OWNER_HEADER, self.expected_owner.clone());
        if single_byte {
            request = request.header(RANGE, range);
        }
        request
            .send()
            .await
            .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))
    }
}

fn valid_namespace(value: &str) -> bool {
    value.len() <= ArtifactStorageLocator::MAX_STORAGE_NAMESPACE_BYTES
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

fn valid_marker_key(key: &str, prefix: &str) -> bool {
    key.len() <= ArtifactStorageLocator::MAX_OBJECT_KEY_BYTES && key.starts_with(prefix)
}

fn valid_version_marker(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= ArtifactStorageLocator::MAX_OBJECT_VERSION_BYTES
        && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn valid_version_id(value: &str) -> bool {
    valid_version_marker(value) && !value.eq_ignore_ascii_case("null")
}

fn checked_version_header<'a>(
    response: &'a Response,
    expected_version: &str,
) -> Result<Option<&'a str>, ArtifactStoreError> {
    let headers = response.headers();
    let version = header(headers, VERSION_HEADER)?;
    if headers.contains_key(DELETE_MARKER_HEADER)
        || headers.contains_key(CONTENT_RANGE)
        || version.is_some_and(|value| value != expected_version)
    {
        return Err(classified(ArtifactStoreErrorKind::Integrity));
    }
    Ok(version)
}

fn provider_error(status: StatusCode) -> ArtifactStoreError {
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return classified(ArtifactStoreErrorKind::AuthorizationDenied);
    }
    if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
        return classified(ArtifactStoreErrorKind::Unavailable);
    }
    classified(ArtifactStoreErrorKind::Integrity)
}

async fn bounded_xml(response: Response, limit: usize) -> Result<Vec<u8>, ArtifactStoreError> {
    if header(response.headers(), CONTENT_ENCODING.as_str())?
        .is_some_and(|value| !value.eq_ignore_ascii_case("identity"))
        || response
            .content_length()
            .is_some_and(|length| !usize::try_from(length).is_ok_and(|length| length <= limit))
    {
        return Err(classified(ArtifactStoreErrorKind::Integrity));
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
        if chunk.len() > limit - body.len() {
            return Err(classified(ArtifactStoreErrorKind::Integrity));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests;
