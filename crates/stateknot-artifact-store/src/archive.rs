// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

//! Version-specific verification of immutable native Amazon S3 archive objects.

use std::{
    fmt,
    num::NonZeroU64,
    path::Path as FilePath,
    process::Stdio,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::StreamExt;
use object_store::{
    aws::{AmazonS3, AmazonS3Builder},
    path::Path,
    signer::{SignedUrlOptions, Signer},
};
use reqwest::{
    Client, ClientBuilder, Method, Response, StatusCode,
    header::{CONTENT_LENGTH, CONTENT_RANGE, HeaderMap, HeaderName, HeaderValue},
};
use sha2::{Digest as _, Sha256};
use stateknot_core::{Digest, Timestamp};
use tokio::{
    fs::File,
    io::{AsyncSeekExt as _, AsyncWriteExt as _},
};

use crate::{ArtifactStoreError, ArtifactStoreErrorKind, error::classified};

mod inventory;
pub use inventory::{S3ArchivedArtifactBinding, VerifiedS3ArtifactInventory};

pub(crate) const SIGNATURE_LIFETIME: Duration = Duration::from_secs(60);
const RETAIN_UNTIL: &str = "x-amz-object-lock-retain-until-date";
const KMS_KEY_ID: &str = "x-amz-server-side-encryption-aws-kms-key-id";
pub(crate) const OWNER_HEADER: HeaderName = HeaderName::from_static("x-amz-expected-bucket-owner");

#[derive(Clone, Eq, PartialEq)]
struct S3VersionLocator {
    key: Path,
    version_id: Box<str>,
}

impl S3VersionLocator {
    fn new(key: &str, version_id: &str) -> Result<Self, ArtifactStoreError> {
        if key.is_empty()
            || key.len() > 1_024
            || key.split('/').any(|part| {
                matches!(part, "" | "." | "..")
                    || !part.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                    })
            })
            || version_id.is_empty()
            || version_id == "null"
            || version_id.len() > 1_024
            || !version_id.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(classified(ArtifactStoreErrorKind::Configuration));
        }
        let key =
            Path::parse(key).map_err(|_| classified(ArtifactStoreErrorKind::Configuration))?;
        Ok(Self {
            key,
            version_id: version_id.into(),
        })
    }
}

/// An expected physical archive version from the trusted backup manifest.
#[derive(Clone, Eq, PartialEq)]
pub struct S3ArchiveVersion {
    locator: S3VersionLocator,
    length: NonZeroU64,
    digest: Digest,
}

impl S3ArchiveVersion {
    /// Binds an exact archive object key and non-null version to its content.
    ///
    /// Archive keys use canonical slash-separated ASCII components containing
    /// letters, digits, hyphens, underscores or periods.
    ///
    /// # Errors
    /// Rejects an invalid object key or a missing, null, or invalid version.
    pub fn new(
        key: &str,
        version_id: &str,
        length: NonZeroU64,
        digest: Digest,
    ) -> Result<Self, ArtifactStoreError> {
        Ok(Self {
            locator: S3VersionLocator::new(key, version_id)?,
            length,
            digest,
        })
    }

    /// Returns the canonical object key.
    #[must_use]
    pub fn key(&self) -> &str {
        self.locator.key.as_ref()
    }

    /// Returns the opaque physical version identifier.
    #[must_use]
    pub fn version_id(&self) -> &str {
        &self.locator.version_id
    }

    /// Returns the expected byte length.
    #[must_use]
    pub const fn length(&self) -> NonZeroU64 {
        self.length
    }

    /// Returns the expected SHA-256 digest of the complete object.
    #[must_use]
    pub const fn digest(&self) -> Digest {
        self.digest
    }
}

impl fmt::Debug for S3ArchiveVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3ArchiveVersion")
            .field("locator", &"<redacted>")
            .finish_non_exhaustive()
    }
}

/// Evidence minted after reading and checking one native S3 object version.
///
/// The proof includes the provider's fixed retain-until time. A later use must
/// compare that time to the current authoritative deadline and policy.
#[derive(Clone)]
pub struct VerifiedS3ArchiveVersion {
    version: S3ArchiveVersion,
    bucket: Box<str>,
    expected_bucket_owner: Box<str>,
    kms_key_arn: Box<str>,
    retain_until: Timestamp,
    verified_at: Timestamp,
}

impl VerifiedS3ArchiveVersion {
    /// Returns the verified key, version, byte length and SHA-256.
    #[must_use]
    pub const fn version(&self) -> &S3ArchiveVersion {
        &self.version
    }

    /// Returns the archive bucket.
    #[must_use]
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Returns the bucket owner bound into the signed request.
    #[must_use]
    pub fn expected_bucket_owner(&self) -> &str {
        &self.expected_bucket_owner
    }

    /// Returns the verified server-side encryption key identifier.
    #[must_use]
    pub fn kms_key_arn(&self) -> &str {
        &self.kms_key_arn
    }

    /// Returns the provider's compliance retention deadline, floored to microseconds.
    #[must_use]
    pub const fn retain_until(&self) -> Timestamp {
        self.retain_until
    }

    /// Returns the verifier's UTC observation after validating the complete body.
    #[must_use]
    pub const fn verified_at(&self) -> Timestamp {
        self.verified_at
    }
}

impl fmt::Debug for VerifiedS3ArchiveVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("VerifiedS3ArchiveVersion")
            .field("locator", &"<redacted>")
            .field("retain_until", &self.retain_until)
            .field("verified_at", &self.verified_at)
            .finish_non_exhaustive()
    }
}

/// A verified S3 object and its private, rewound input for a restore process.
///
/// The downloaded bytes remain in a temporary file until the input is closed.
/// The file has no pathname that the restore process must reopen.
pub struct VerifiedS3ArchiveRestoreInput {
    version: VerifiedS3ArchiveVersion,
    file: std::fs::File,
}

impl VerifiedS3ArchiveRestoreInput {
    /// Consumes the download and yields the version evidence and same input
    /// for a trusted `pg_restore` process.
    #[must_use]
    pub fn into_parts(self) -> (VerifiedS3ArchiveVersion, Stdio) {
        (self.version, Stdio::from(self.file))
    }
}

/// Read-only verifier for fixed COMPLIANCE retention on native Amazon S3.
///
/// The verifier uses a general-purpose bucket in the commercial AWS partition
/// and explicitly supplied
/// short-lived STS credentials. It connects directly to native S3 with
/// verified TLS.
pub struct S3ArchiveVerifier {
    signer: AmazonS3,
    client: Client,
    bucket: Box<str>,
    expected_owner: HeaderValue,
    expected_kms_key: Box<str>,
    maximum_bytes: NonZeroU64,
    timeout: Duration,
}

struct LockedObjectObservation {
    retain_until: Timestamp,
    verified_at: Timestamp,
}

impl fmt::Debug for S3ArchiveVerifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3ArchiveVerifier")
            .field("configuration", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl S3ArchiveVerifier {
    /// Configures native AWS verification with a fixed account, KMS key and resource limits.
    ///
    /// Supply the concrete KMS key ARN and the 12-digit expected bucket owner.
    /// Provide a short-lived session in `AWS_ACCESS_KEY_ID`,
    /// `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`.
    /// The timeout covers signing, transport and hashing. The host clock must be
    /// synchronized with UTC.
    ///
    /// # Errors
    /// Rejects an invalid AWS configuration or unavailable client initialization.
    pub fn from_env(
        bucket: &str,
        region: &str,
        expected_bucket_owner: &str,
        expected_kms_key: &str,
        maximum_bytes: NonZeroU64,
        timeout: Duration,
    ) -> Result<Self, ArtifactStoreError> {
        let expected_owner = native_s3_owner(bucket, region, expected_bucket_owner)?;
        if !valid_kms_key(expected_kms_key, region)
            || timeout.is_zero()
            || Instant::now().checked_add(timeout).is_none()
        {
            return Err(classified(ArtifactStoreErrorKind::Configuration));
        }
        let signer = native_s3_signer(bucket, region)?;
        Ok(Self {
            signer,
            client: archive_http_client_builder()
                .https_only(true)
                .build()
                .map_err(|_| classified(ArtifactStoreErrorKind::Configuration))?,
            bucket: bucket.into(),
            expected_owner,
            expected_kms_key: expected_kms_key.into(),
            maximum_bytes,
            timeout,
        })
    }

    /// Reads and verifies the exact manifest version and its fixed retention.
    ///
    /// The required deadline comes from the trusted archive policy. The full
    /// object is hashed as a bounded stream and no content is retained by this
    /// operation. Verify an independently restored database before recording
    /// the archive as recoverable.
    ///
    /// # Errors
    /// Rejects exceeded limits, invalid retention, a mismatched version or
    /// encryption key, or content that disagrees with the manifest.
    pub async fn verify(
        &self,
        object: &S3ArchiveVersion,
        retain_at_least_until: Timestamp,
    ) -> Result<VerifiedS3ArchiveVersion, ArtifactStoreError> {
        self.check_request(object, retain_at_least_until)?;
        tokio::time::timeout(
            self.timeout,
            self.read_locked_version(object, retain_at_least_until, None),
        )
        .await
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?
    }

    /// Downloads and verifies the native archive before exposing restore input.
    ///
    /// Use a trusted private encrypted staging directory with sufficient space
    /// for the manifest's declared length and an OS-enforced storage quota.
    /// The same download is checked for version, size, hash, encryption and
    /// retention, then rewound before use. Only the downloaded file handle
    /// reaches the restore process. The method has no database side effects.
    ///
    /// # Errors
    /// Rejects an invalid or unavailable object, exceeded limits, or a staging
    /// failure. A failed check yields no input for a restore process.
    pub async fn download_for_restore(
        &self,
        object: &S3ArchiveVersion,
        retain_at_least_until: Timestamp,
        staging_dir: &FilePath,
    ) -> Result<VerifiedS3ArchiveRestoreInput, ArtifactStoreError> {
        self.check_request(object, retain_at_least_until)?;
        let staging_dir = staging_dir.to_owned();
        tokio::time::timeout(self.timeout, async {
            let file = tokio::task::spawn_blocking(move || tempfile::tempfile_in(staging_dir))
                .await
                .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?
                .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
            let mut file = File::from_std(file);
            let version = self
                .read_locked_version(object, retain_at_least_until, Some(&mut file))
                .await?;
            Ok(VerifiedS3ArchiveRestoreInput {
                version,
                file: file.into_std().await,
            })
        })
        .await
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?
    }

    fn check_request(
        &self,
        object: &S3ArchiveVersion,
        retain_at_least_until: Timestamp,
    ) -> Result<(), ArtifactStoreError> {
        if object.length > self.maximum_bytes || retain_at_least_until <= now()? {
            return Err(classified(ArtifactStoreErrorKind::PolicyDenied));
        }
        Ok(())
    }

    async fn read_locked_version(
        &self,
        object: &S3ArchiveVersion,
        retain_at_least_until: Timestamp,
        staging: Option<&mut File>,
    ) -> Result<VerifiedS3ArchiveVersion, ArtifactStoreError> {
        let observation = self
            .read_locked_object(
                &object.locator,
                object.length.get(),
                object.digest,
                retain_at_least_until,
                staging,
            )
            .await?;
        Ok(VerifiedS3ArchiveVersion {
            version: object.clone(),
            bucket: self.bucket.clone(),
            expected_bucket_owner: self.expected_bucket_owner()?.into(),
            kms_key_arn: self.expected_kms_key.clone(),
            retain_until: observation.retain_until,
            verified_at: observation.verified_at,
        })
    }

    fn expected_bucket_owner(&self) -> Result<&str, ArtifactStoreError> {
        self.expected_owner
            .to_str()
            .map_err(|_| classified(ArtifactStoreErrorKind::Configuration))
    }

    async fn read_locked_object(
        &self,
        locator: &S3VersionLocator,
        length: u64,
        digest: Digest,
        retain_at_least_until: Timestamp,
        staging: Option<&mut File>,
    ) -> Result<LockedObjectObservation, ArtifactStoreError> {
        let version_id: &str = &locator.version_id;
        let options = SignedUrlOptions::new()
            .with_query([("versionId", version_id)])
            .with_signed_header(OWNER_HEADER, self.expected_owner.clone());
        let url = self
            .signer
            .signed_url_opts(Method::GET, &locator.key, SIGNATURE_LIFETIME, &options)
            .await
            .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
        let response = self
            .client
            .get(url)
            .header(OWNER_HEADER, self.expected_owner.clone())
            .send()
            .await
            .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
        let retain_until = validate_response(
            &response,
            version_id,
            length,
            &self.expected_kms_key,
            retain_at_least_until,
        )?;
        verify_bytes(response, length, digest, staging).await?;
        let verified_at = now()?;
        if retain_until <= verified_at || retain_at_least_until <= verified_at {
            return Err(classified(ArtifactStoreErrorKind::PolicyDenied));
        }
        Ok(LockedObjectObservation {
            retain_until,
            verified_at,
        })
    }
}

pub(crate) fn native_s3_owner(
    bucket: &str,
    region: &str,
    owner: &str,
) -> Result<HeaderValue, ArtifactStoreError> {
    let valid_region = region.len() <= 32
        && region
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase)
        && region.as_bytes().last().is_some_and(u8::is_ascii_digit)
        && region
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
    if !valid_bucket(bucket) || !valid_region || !valid_account(owner) {
        return Err(classified(ArtifactStoreErrorKind::Configuration));
    }
    HeaderValue::from_str(owner).map_err(|_| classified(ArtifactStoreErrorKind::Configuration))
}

pub(crate) fn native_s3_signer(bucket: &str, region: &str) -> Result<AmazonS3, ArtifactStoreError> {
    AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region(region)
        .with_access_key_id(session_credential("AWS_ACCESS_KEY_ID")?)
        .with_secret_access_key(session_credential("AWS_SECRET_ACCESS_KEY")?)
        .with_token(session_credential("AWS_SESSION_TOKEN")?)
        .with_virtual_hosted_style_request(false)
        .build()
        .map_err(|_| classified(ArtifactStoreErrorKind::Configuration))
}

pub(crate) fn archive_http_client_builder() -> ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .referer(false)
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
}

fn session_credential(name: &str) -> Result<String, ArtifactStoreError> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_graphic()))
        .ok_or_else(|| classified(ArtifactStoreErrorKind::Configuration))
}

fn valid_bucket(bucket: &str) -> bool {
    (3..=63).contains(&bucket.len())
        && bucket.parse::<std::net::Ipv4Addr>().is_err()
        && bucket.split('.').all(|part| {
            !part.is_empty()
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
}

fn valid_account(account: &str) -> bool {
    account.len() == 12 && account.bytes().all(|byte| byte.is_ascii_digit())
}

fn valid_kms_key(key: &str, expected_region: &str) -> bool {
    let mut components = key.splitn(6, ':');
    let (Some("arn"), Some("aws"), Some("kms"), Some(region), Some(account), Some(id)) = (
        components.next(),
        components.next(),
        components.next(),
        components.next(),
        components.next(),
        components.next(),
    ) else {
        return false;
    };
    region == expected_region
        && valid_account(account)
        && id.strip_prefix("key/").is_some_and(|id| !id.is_empty())
        && key.len() <= 2_048
        && key.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn header<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> Result<Option<&'a str>, ArtifactStoreError> {
    let values = headers.get_all(name);
    let mut values = values.iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(classified(ArtifactStoreErrorKind::Integrity));
    }
    value
        .map(|value| {
            value
                .to_str()
                .map_err(|_| classified(ArtifactStoreErrorKind::Integrity))
        })
        .transpose()
}

fn validate_response(
    response: &Response,
    expected_version_id: &str,
    expected_length: u64,
    kms_key: &str,
    minimum_retention: Timestamp,
) -> Result<Timestamp, ArtifactStoreError> {
    match response.status() {
        StatusCode::OK => {}
        StatusCode::NOT_FOUND => return Err(classified(ArtifactStoreErrorKind::NotFound)),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            return Err(classified(ArtifactStoreErrorKind::AuthorizationDenied));
        }
        status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
            return Err(classified(ArtifactStoreErrorKind::Unavailable));
        }
        _ => return Err(classified(ArtifactStoreErrorKind::Integrity)),
    }
    let headers = response.headers();
    let length = header(headers, CONTENT_LENGTH.as_str())?
        .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse::<u64>().ok());
    if header(headers, "x-amz-version-id")? != Some(expected_version_id)
        || length != Some(expected_length)
        || headers.contains_key(CONTENT_RANGE)
        || headers.contains_key("x-amz-delete-marker")
        || header(headers, "x-amz-server-side-encryption")? != Some("aws:kms")
        || header(headers, KMS_KEY_ID)? != Some(kms_key)
    {
        return Err(classified(ArtifactStoreErrorKind::Integrity));
    }
    if header(headers, "x-amz-object-lock-mode")? != Some("COMPLIANCE")
        || !matches!(
            header(headers, "x-amz-object-lock-event-hold")?,
            None | Some("OFF")
        )
        || headers.contains_key("x-amz-object-lock-event-hold-duration-days")
        || headers.contains_key("x-amz-object-lock-event-hold-duration-years")
    {
        return Err(classified(ArtifactStoreErrorKind::PolicyDenied));
    }
    let observed_at = now()?;
    header(headers, RETAIN_UNTIL)?
        .and_then(provider_utc)
        .filter(|value| *value >= minimum_retention && *value > observed_at)
        .ok_or_else(|| classified(ArtifactStoreErrorKind::PolicyDenied))
}

pub(crate) async fn verify_bytes(
    response: Response,
    length: u64,
    digest: Digest,
    mut staging: Option<&mut File>,
) -> Result<(), ArtifactStoreError> {
    let mut stream = response.bytes_stream();
    let mut remaining = length;
    let mut hasher = Sha256::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
        let count = u64::try_from(chunk.len())
            .map_err(|_| classified(ArtifactStoreErrorKind::Integrity))?;
        remaining = remaining
            .checked_sub(count)
            .ok_or_else(|| classified(ArtifactStoreErrorKind::Integrity))?;
        hasher.update(&chunk);
        if let Some(file) = &mut staging {
            file.write_all(&chunk)
                .await
                .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
        }
    }
    if remaining != 0 || Digest::from_sha256(hasher.finalize().into()) != digest {
        return Err(classified(ArtifactStoreErrorKind::Integrity));
    }
    if let Some(file) = staging {
        file.flush()
            .await
            .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
        file.rewind()
            .await
            .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
    }
    Ok(())
}

fn provider_utc(value: &str) -> Option<Timestamp> {
    let utc = value
        .strip_suffix('Z')
        .or_else(|| value.strip_suffix("+00:00"))?;
    let (whole, fraction) = match utc.split_once('.') {
        Some((whole, fraction)) if !fraction.is_empty() => (whole, fraction),
        Some(_) => return None,
        None => (utc, ""),
    };
    if whole.len() != 19
        || fraction.len() > 9
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    // Never round the provider's deadline up when converting to microseconds.
    let fraction = &fraction[..fraction.len().min(6)];
    format!("{whole}.{fraction:0<6}Z").parse().ok()
}

fn now() -> Result<Timestamp, ArtifactStoreError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
    let micros = i64::try_from(elapsed.as_micros())
        .map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))?;
    Timestamp::from_unix_micros(micros).map_err(|_| classified(ArtifactStoreErrorKind::Unavailable))
}

#[cfg(test)]
pub(crate) mod tests;
