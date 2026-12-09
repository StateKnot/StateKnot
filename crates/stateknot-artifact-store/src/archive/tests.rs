// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fmt::Write as _, num::NonZeroU64, time::Duration};

use object_store::aws::AmazonS3Builder;
use reqwest::{Url, header::HeaderValue};
use stateknot_core::{Digest, Timestamp};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    task::JoinHandle,
    time::timeout,
};

use super::{
    S3ArchiveVerifier, S3ArchiveVersion, VerifiedS3ArchiveVersion, archive_http_client_builder,
};
use crate::{ArtifactStoreError, ArtifactStoreErrorKind};

mod inventory;
mod retired_run;

const BUCKET: &str = "stateknot-test-archives";
const OWNER: &str = "123456789012";
const KEY: &str = "tenant/run/journal.archive";
const VERSION_ID: &str = "fixture+/version=";
const KMS_KEY: &str = "arn:aws:kms:us-east-1:123456789012:key/12345678-1234-1234-1234-123456789012";
const BODY: &[u8] = b"retired archive proof";
const RETAIN_UNTIL: &str = "2099-12-08T00:00:00.000Z";
const MINIMUM_RETENTION: &str = "2099-12-01T00:00:00.000000Z";
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn expected_version() -> S3ArchiveVersion {
    S3ArchiveVersion::new(
        KEY,
        VERSION_ID,
        NonZeroU64::new(u64::try_from(BODY.len()).unwrap()).unwrap(),
        Digest::sha256(BODY),
    )
    .unwrap()
}

fn object_response(status: &str, body: &[u8], changes: &[(&str, Option<&str>)]) -> Vec<u8> {
    let mut headers = BTreeMap::from([
        ("connection", "close".to_owned()),
        // Keep the declared length when substituting bytes to exercise truncation.
        ("content-length", BODY.len().to_string()),
        ("x-amz-version-id", VERSION_ID.to_owned()),
        ("x-amz-object-lock-mode", "COMPLIANCE".to_owned()),
        (
            "x-amz-object-lock-retain-until-date",
            RETAIN_UNTIL.to_owned(),
        ),
        ("x-amz-server-side-encryption", "aws:kms".to_owned()),
        (
            "x-amz-server-side-encryption-aws-kms-key-id",
            KMS_KEY.to_owned(),
        ),
    ]);
    for &(name, value) in changes {
        if let Some(value) = value {
            headers.insert(name, value.to_owned());
        } else {
            headers.remove(name);
        }
    }
    let mut head = format!("HTTP/1.1 {status}\r\n");
    for (name, value) in headers {
        write!(head, "{name}: {value}\r\n").unwrap();
    }
    head.push_str("\r\n");
    let mut response = head.into_bytes();
    response.extend_from_slice(body);
    response
}

async fn observe_archive(
    response: Vec<u8>,
) -> (String, Result<VerifiedS3ArchiveVersion, ArtifactStoreError>) {
    let (origin, server) = serve_archive_once(response).await;
    let verifier = loopback_verifier(&origin, NonZeroU64::new(1024).unwrap());
    let result = verifier
        .verify(&expected_version(), MINIMUM_RETENTION.parse().unwrap())
        .await;
    (archive_request(server).await, result)
}

async fn serve_archive_once(response: Vec<u8>) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { serve_archive_response(&listener, &response).await });
    (origin, server)
}

pub(crate) async fn serve_archive_many<const N: usize>(
    responses: [Vec<u8>; N],
) -> (String, JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut requests = Vec::with_capacity(N);
        for response in responses {
            requests.push(serve_archive_response(&listener, &response).await);
        }
        requests
    });
    (origin, server)
}

async fn serve_archive_response(listener: &TcpListener, response: &[u8]) -> String {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let read = socket.read(&mut chunk).await.unwrap();
        assert_ne!(read, 0, "request ended before the HTTP headers");
        request.extend_from_slice(&chunk[..read]);
        assert!(request.len() <= 16 * 1024, "request headers are oversized");
        if request.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    socket.write_all(response).await.unwrap();
    String::from_utf8(request).unwrap()
}

fn loopback_verifier(origin: &str, maximum_bytes: NonZeroU64) -> S3ArchiveVerifier {
    let signer = AmazonS3Builder::new()
        .with_region("us-east-1")
        .with_bucket_name(BUCKET)
        .with_access_key_id("fixture-access")
        .with_secret_access_key("fixture-secret")
        .with_token("fixture-session+/=")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_endpoint(origin)
        .build()
        .unwrap();
    S3ArchiveVerifier {
        signer,
        client: archive_http_client_builder().build().unwrap(),
        bucket: BUCKET.into(),
        expected_owner: HeaderValue::from_static(OWNER),
        expected_kms_key: KMS_KEY.into(),
        maximum_bytes,
        timeout: TEST_TIMEOUT,
    }
}

pub(crate) async fn archive_request<T>(mut server: JoinHandle<T>) -> T {
    if let Ok(request) = timeout(TEST_TIMEOUT, &mut server).await {
        return request.unwrap();
    }
    server.abort();
    let _ = server.await;
    panic!("archive verifier did not reach the loopback server");
}

pub(crate) fn request_header<'a>(request: &'a str, name: &str) -> Option<&'a str> {
    request
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim())
}

#[tokio::test]
async fn exact_version_binds_the_bucket_owner_and_verifies_full_bytes() {
    let (request, result) = observe_archive(object_response(
        "200 OK",
        BODY,
        &[("x-amz-object-lock-event-hold", Some("OFF"))],
    ))
    .await;
    let verified = result.unwrap();
    assert_eq!(verified.version(), &expected_version());
    assert_eq!(
        verified.retain_until(),
        "2099-12-08T00:00:00.000000Z".parse::<Timestamp>().unwrap()
    );

    let mut request_line = request.lines().next().unwrap().split_whitespace();
    assert_eq!(request_line.next(), Some("GET"));
    let target = request_line.next().unwrap();
    let url = Url::parse(&format!("http://127.0.0.1{target}")).unwrap();
    assert_eq!(url.path(), format!("/{BUCKET}/{KEY}"));
    let query: BTreeMap<_, _> = url.query_pairs().collect();
    assert_eq!(query["versionId"], VERSION_ID);
    assert_eq!(query["X-Amz-Algorithm"], "AWS4-HMAC-SHA256");
    assert_eq!(query["X-Amz-Security-Token"], "fixture-session+/=");
    let signature = query["X-Amz-Signature"].as_bytes();
    assert_eq!(signature.len(), 64);
    assert!(signature.iter().all(u8::is_ascii_hexdigit));
    assert!(
        query["X-Amz-SignedHeaders"]
            .split(';')
            .any(|name| name == "x-amz-expected-bucket-owner")
    );
    assert_eq!(
        request_header(&request, "x-amz-expected-bucket-owner"),
        Some(OWNER)
    );
    assert_eq!(request_header(&request, "range"), None);
}

#[tokio::test]
async fn rejects_wrong_version_encryption_length_and_range_metadata() {
    for (name, value) in [
        ("x-amz-version-id", Some("another-version")),
        ("x-amz-version-id", None),
        ("x-amz-server-side-encryption", Some("AES256")),
        (
            "x-amz-server-side-encryption-aws-kms-key-id",
            Some("another-key"),
        ),
        ("content-length", Some("1")),
        ("content-range", Some("bytes 0-0/1")),
        ("x-amz-delete-marker", Some("true")),
    ] {
        let body = if name == "content-length" {
            &BODY[..1]
        } else {
            BODY
        };
        let (_, result) = observe_archive(object_response("200 OK", body, &[(name, value)])).await;
        assert_eq!(
            result
                .expect_err("invalid object metadata was accepted")
                .kind(),
            ArtifactStoreErrorKind::Integrity,
            "{name} = {value:?}"
        );
    }
}

#[tokio::test]
async fn rejects_missing_governance_and_insufficient_retention() {
    for (name, value) in [
        ("x-amz-object-lock-mode", None),
        ("x-amz-object-lock-mode", Some("GOVERNANCE")),
        ("x-amz-object-lock-retain-until-date", None),
        (
            "x-amz-object-lock-retain-until-date",
            Some("2099-11-30T00:00:00Z"),
        ),
        (
            "x-amz-object-lock-retain-until-date",
            Some("2000-01-01T00:00:00Z"),
        ),
        ("x-amz-object-lock-event-hold", Some("ON")),
        ("x-amz-object-lock-event-hold-duration-days", Some("7")),
    ] {
        let (_, result) = observe_archive(object_response("200 OK", BODY, &[(name, value)])).await;
        assert_eq!(
            result
                .expect_err("unproven archive retention was accepted")
                .kind(),
            ArtifactStoreErrorKind::PolicyDenied,
            "{name} = {value:?}"
        );
    }
}

#[tokio::test]
async fn rejects_wrong_digest_and_incomplete_body() {
    let mut corrupted = BODY.to_vec();
    corrupted[0] ^= 1;
    let (_, result) = observe_archive(object_response("200 OK", &corrupted, &[])).await;
    assert_eq!(
        result.expect_err("corrupt archive was accepted").kind(),
        ArtifactStoreErrorKind::Integrity
    );

    let (_, result) =
        observe_archive(object_response("200 OK", &BODY[..BODY.len() - 1], &[])).await;
    assert!(result.is_err(), "truncated archive was accepted");
}

#[tokio::test]
async fn never_follows_a_redirect_from_the_object_version() {
    let destination = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let location = format!(
        "http://{}/another-object",
        destination.local_addr().unwrap()
    );
    let (_, result) = observe_archive(object_response(
        "307 Temporary Redirect",
        BODY,
        &[("location", Some(&location))],
    ))
    .await;
    assert!(result.is_err(), "redirect was accepted as an archive");
    assert!(
        timeout(Duration::from_millis(50), destination.accept())
            .await
            .is_err(),
        "archive verifier connected to the redirect destination"
    );
}

#[tokio::test]
async fn preserves_denied_and_missing_object_classifications() {
    for (status, expected) in [
        ("403 Forbidden", ArtifactStoreErrorKind::AuthorizationDenied),
        ("404 Not Found", ArtifactStoreErrorKind::NotFound),
    ] {
        let (_, result) = observe_archive(object_response(status, BODY, &[])).await;
        assert_eq!(
            result.expect_err("remote failure was accepted").kind(),
            expected
        );
    }
}
