// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fmt::Write as _, time::Duration};

use object_store::aws::AmazonS3Builder;
use reqwest::{Url, header::HeaderValue};
use stateknot_core::{ArtifactId, Digest, TenantId};
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::{
    ArtifactStoreErrorKind,
    archive::{
        archive_http_client_builder,
        tests::{archive_request, request_header, serve_archive_many},
    },
};

use super::{
    S3ManagedPublication, S3PublicationInspector, S3PublicationVersionCursor,
    S3PublicationVersionStatus,
};

const BUCKET: &str = "stateknot-test-managed-publications";
const OWNER: &str = "123456789012";
const NAMESPACE: &str = "managed-artifacts";
const REGION: &str = "us-east-1";
const VERSION: &str = "older+/version=%2F";
const CURSOR_VERSION: &str = "marker+/version=%3B";
const TEST_TIMEOUT: Duration = Duration::from_secs(5);
const NO_SUCH_VERSION: &str = r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchVersion</Code><Message>The specified version does not exist.</Message><RequestId>fixture</RequestId></Error>"#;

fn loopback_inspector(origin: &str, bucket: &str) -> S3PublicationInspector {
    let signer = AmazonS3Builder::new()
        .with_region(REGION)
        .with_bucket_name(bucket)
        .with_access_key_id("fixture-access")
        .with_secret_access_key("fixture-secret")
        .with_token("fixture-session+/=")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_endpoint(origin)
        .build()
        .unwrap();
    S3PublicationInspector {
        signer,
        client: archive_http_client_builder().build().unwrap(),
        storage_namespace: NAMESPACE.into(),
        bucket: bucket.into(),
        region: REGION.into(),
        expected_owner: HeaderValue::from_static(OWNER),
        timeout: TEST_TIMEOUT,
    }
}

fn publication(namespace: &str) -> S3ManagedPublication {
    let tenant = TenantId::new("inventory-tenant").unwrap();
    let artifact = ArtifactId::generate();
    let generation = Uuid::now_v7();
    let tenant_digest = Digest::sha256(tenant.as_str()).to_string();
    let tenant_hex = tenant_digest.strip_prefix("sha256:").unwrap();
    let key = format!("stateknot/artifacts/v2/{tenant_hex}/{artifact}/{generation}");
    S3ManagedPublication::new(namespace, &tenant, artifact, generation, &key).unwrap()
}

fn response(status: &str, body: &str, headers: &[(&str, &str)]) -> Vec<u8> {
    let mut reply = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (name, value) in headers {
        write!(reply, "{name}: {value}\r\n").unwrap();
    }
    write!(reply, "\r\n{body}").unwrap();
    reply.into_bytes()
}

fn list_xml(bucket: &str, prefix: &str, markers: &str, entries: &str) -> String {
    let prefix = prefix.replace('/', "%2F");
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Name>{bucket}</Name><Prefix>{prefix}</Prefix><MaxKeys>64</MaxKeys><EncodingType>url</EncodingType>
{markers}{entries}
</ListVersionsResult>"#
    )
}

fn version_xml(key: &str, id: &str, bytes: u64) -> String {
    let key = key.replace('/', "%2F");
    format!(
        r#"<Version><Key>{key}</Key><VersionId>{id}</VersionId><IsLatest>false</IsLatest>
<LastModified>2026-12-09T05:01:00.000Z</LastModified><ETag>"fixture"</ETag><Size>{bytes}</Size>
<StorageClass>STANDARD</StorageClass><Owner><ID>canonical-owner-id</ID></Owner></Version>"#
    )
}

fn assert_signed_request(request: &str, method: &str, path: &str) -> BTreeMap<String, String> {
    let mut request_line = request.lines().next().unwrap().split_whitespace();
    assert_eq!(request_line.next(), Some(method));
    let target = request_line.next().unwrap();
    let url = Url::parse(&format!("http://127.0.0.1{target}")).unwrap();
    assert_eq!(url.path(), path);
    let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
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
        request_header(request, "x-amz-expected-bucket-owner"),
        Some(OWNER)
    );
    query
}

#[tokio::test]
async fn retired_publication_listing_preserves_exact_versions_and_opaque_pagination() {
    let publication = publication(NAMESPACE);
    let key = publication.object_key();
    let marker_key = key.replace('/', "%2F");
    let delete_marker = format!(
        "<DeleteMarker><Key>{marker_key}</Key><VersionId>{CURSOR_VERSION}</VersionId>\
         <IsLatest>true</IsLatest><LastModified>2026-12-09T05:00:00.000Z</LastModified></DeleteMarker>"
    );
    let first_page = list_xml(
        BUCKET,
        key,
        &format!(
            "<KeyMarker/><VersionIdMarker/><IsTruncated>true</IsTruncated>\
             <NextKeyMarker>{marker_key}</NextKeyMarker>\
             <NextVersionIdMarker>{CURSOR_VERSION}</NextVersionIdMarker>"
        ),
        &(version_xml(key, VERSION, 0) + &delete_marker),
    );
    let last_page = list_xml(
        BUCKET,
        key,
        &format!(
            "<KeyMarker>{marker_key}</KeyMarker><VersionIdMarker>{CURSOR_VERSION}</VersionIdMarker>\
             <IsTruncated>false</IsTruncated>"
        ),
        &(version_xml(key, "late-upload", 9)
            + &version_xml(&format!("{key}-another-key"), "neighbour", 13)),
    );
    let (origin, server) = serve_archive_many([
        response("200 OK", &first_page, &[]),
        response("200 OK", &last_page, &[]),
    ])
    .await;
    let inspector = loopback_inspector(&origin, BUCKET);

    let first = inspector.list_versions(&publication, None).await.unwrap();
    assert_eq!(first.versions().len(), 1);
    assert_eq!(first.versions()[0].version_id(), VERSION);
    assert_eq!(first.versions()[0].byte_length(), 0);

    let last = inspector
        .list_versions(&publication, Some(first.next_cursor().unwrap()))
        .await
        .unwrap();
    assert_eq!(last.versions().len(), 1);
    assert_eq!(last.versions()[0].version_id(), "late-upload");
    assert_eq!(last.versions()[0].byte_length(), 9);
    assert!(last.next_cursor().is_none());

    let requests = archive_request(server).await;
    for request in &requests {
        let query = assert_signed_request(request, "GET", &format!("/{BUCKET}/"));
        assert_eq!(query["versions"], "");
        assert_eq!(query["encoding-type"], "url");
        assert_eq!(query["prefix"], key);
        assert_eq!(query["max-keys"], "64");
        assert!(!query.contains_key("versionId"));
    }
    let first_request = assert_signed_request(&requests[0], "GET", &format!("/{BUCKET}/"));
    assert!(!first_request.contains_key("key-marker"));
    assert!(!first_request.contains_key("version-id-marker"));
    let last_request = assert_signed_request(&requests[1], "GET", &format!("/{BUCKET}/"));
    assert_eq!(last_request["key-marker"], key);
    assert_eq!(last_request["version-id-marker"], CURSOR_VERSION);
}

#[tokio::test]
async fn continuation_rejects_a_different_generation_namespace_or_bucket() {
    let selected = publication(NAMESPACE);
    let key = selected.object_key();
    let marker_key = key.replace('/', "%2F");
    let first_page = list_xml(
        BUCKET,
        key,
        &format!(
            "<KeyMarker/><VersionIdMarker/><IsTruncated>true</IsTruncated>\
             <NextKeyMarker>{marker_key}</NextKeyMarker><NextVersionIdMarker>{VERSION}</NextVersionIdMarker>"
        ),
        &version_xml(key, VERSION, 1),
    );
    let last_page = list_xml(
        BUCKET,
        key,
        &format!(
            "<KeyMarker>{marker_key}</KeyMarker><VersionIdMarker>{VERSION}</VersionIdMarker>\
             <IsTruncated>false</IsTruncated>"
        ),
        "",
    );
    let (origin, server) = serve_archive_many([
        response("200 OK", &first_page, &[]),
        response("200 OK", &last_page, &[]),
    ])
    .await;
    let inspector = loopback_inspector(&origin, BUCKET);
    let first = inspector.list_versions(&selected, None).await.unwrap();
    let saved = serde_json::to_vec(first.next_cursor().unwrap()).unwrap();
    let restored = serde_json::from_slice::<S3PublicationVersionCursor>(&saved).unwrap();
    let cursor = Some(&restored);
    assert!(
        inspector
            .list_versions(&publication(NAMESPACE), cursor)
            .await
            .is_err()
    );
    assert!(
        inspector
            .list_versions(&publication("different-namespace"), cursor)
            .await
            .is_err()
    );
    assert!(
        loopback_inspector(&origin, "stateknot-other-bucket")
            .list_versions(&selected, cursor)
            .await
            .is_err()
    );

    // The reply queue can only serve the genuine first and continuation requests.
    assert!(
        inspector
            .list_versions(&selected, cursor)
            .await
            .unwrap()
            .next_cursor()
            .is_none()
    );
    let requests = archive_request(server).await;
    for request in &requests {
        assert_eq!(
            assert_signed_request(request, "GET", &format!("/{BUCKET}/"))["prefix"],
            key
        );
    }
}

#[tokio::test]
async fn malformed_unbound_or_incompletely_paginated_xml_is_rejected() {
    let publication = publication(NAMESPACE);
    let key = publication.object_key();
    let wrong_bucket = list_xml(
        "different-bucket",
        key,
        "<KeyMarker/><VersionIdMarker/><IsTruncated>false</IsTruncated>",
        "",
    );
    let incomplete_cursor = list_xml(
        BUCKET,
        key,
        "<KeyMarker/><VersionIdMarker/><IsTruncated>true</IsTruncated>",
        &version_xml(key, VERSION, 0),
    );
    for xml in [
        wrong_bucket.as_str(),
        incomplete_cursor.as_str(),
        "<ListVersionsResult>",
    ] {
        let (origin, server) = serve_archive_many([response("200 OK", xml, &[])]).await;
        assert!(
            loopback_inspector(&origin, BUCKET)
                .list_versions(&publication, None)
                .await
                .is_err()
        );
        archive_request(server).await;
    }
}

#[tokio::test]
async fn provider_page_cap_counts_non_actionable_entries() {
    let publication = publication(NAMESPACE);
    let key = publication.object_key();
    let encoded_key = key.replace('/', "%2F");
    let mut entries = String::new();
    for id in 0..65 {
        write!(
            entries,
            "<DeleteMarker><Key>{encoded_key}</Key><VersionId>marker-{id}</VersionId>\
             <IsLatest>false</IsLatest>\
             <LastModified>2026-12-09T05:00:00.000Z</LastModified></DeleteMarker>"
        )
        .unwrap();
    }
    let xml = list_xml(
        BUCKET,
        key,
        "<KeyMarker/><VersionIdMarker/><IsTruncated>false</IsTruncated>",
        &entries,
    );
    let (origin, server) = serve_archive_many([response("200 OK", &xml, &[])]).await;
    assert!(
        loopback_inspector(&origin, BUCKET)
            .list_versions(&publication, None)
            .await
            .is_err()
    );
    archive_request(server).await;
}

#[tokio::test]
async fn exact_head_observes_a_historical_version() {
    let publication = publication(NAMESPACE);
    let (origin, server) =
        serve_archive_many([response("200 OK", "", &[("x-amz-version-id", VERSION)])]).await;
    let status = loopback_inspector(&origin, BUCKET)
        .observe_version(&publication, VERSION)
        .await
        .unwrap();
    assert!(matches!(status, S3PublicationVersionStatus::Present));
    let requests = archive_request(server).await;
    let path = format!("/{BUCKET}/{}", publication.object_key());
    let query = assert_signed_request(&requests[0], "HEAD", &path);
    assert_eq!(query["versionId"], VERSION);
    assert!(request_header(&requests[0], "range").is_none());
}

#[tokio::test]
async fn verifies_full_bytes_at_the_requested_version_including_empty_objects() {
    let publication = publication(NAMESPACE);
    let path = format!("/{BUCKET}/{}", publication.object_key());
    for body in ["historical payload é", ""] {
        let reply = response(
            "200 OK",
            body,
            &[
                ("x-amz-version-id", VERSION),
                ("Content-Encoding", "identity"),
            ],
        );
        let (origin, server) = serve_archive_many([reply]).await;
        loopback_inspector(&origin, BUCKET)
            .verify_version_bytes(
                &publication,
                VERSION,
                u64::try_from(body.len()).unwrap(),
                Digest::sha256(body),
            )
            .await
            .unwrap();
        let requests = archive_request(server).await;
        assert_eq!(requests.len(), 1);
        let query = assert_signed_request(&requests[0], "GET", &path);
        assert_eq!(query["versionId"], VERSION);
        assert!(request_header(&requests[0], "range").is_none());
    }
}

#[tokio::test]
async fn refuses_unbound_partial_transformed_or_changed_version_bytes() {
    const BODY: &str = "source";
    let publication = publication(NAMESPACE);
    let path = format!("/{BUCKET}/{}", publication.object_key());
    let version_header = ("x-amz-version-id", VERSION);
    let chunked = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nx-amz-version-id: {VERSION}\r\nTransfer-Encoding: chunked\r\n\r\n6\r\n{BODY}\r\n0\r\n\r\n"
    );
    for (reply, classification) in [
        (
            response("200 OK", "alter!", &[version_header]),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response("200 OK", "short", &[version_header]),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response("200 OK", "oversized", &[version_header]),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response("200 OK", BODY, &[]),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response(
                "200 OK",
                BODY,
                &[("x-amz-version-id", "different-current-version")],
            ),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response("200 OK", BODY, &[version_header, version_header]),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response(
                "200 OK",
                BODY,
                &[version_header, ("x-amz-delete-marker", "true")],
            ),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response(
                "200 OK",
                BODY,
                &[version_header, ("Content-Encoding", "gzip")],
            ),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response(
                "200 OK",
                BODY,
                &[version_header, ("Content-Range", "bytes 0-5/6")],
            ),
            ArtifactStoreErrorKind::Integrity,
        ),
        (chunked.into_bytes(), ArtifactStoreErrorKind::Integrity),
        (
            response("206 Partial Content", BODY, &[version_header]),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response("404 Not Found", NO_SUCH_VERSION, &[]),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            response("403 Forbidden", "", &[]),
            ArtifactStoreErrorKind::AuthorizationDenied,
        ),
    ] {
        let (origin, server) = serve_archive_many([reply]).await;
        let error = loopback_inspector(&origin, BUCKET)
            .verify_version_bytes(
                &publication,
                VERSION,
                u64::try_from(BODY.len()).unwrap(),
                Digest::sha256(BODY),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), classification);
        let requests = archive_request(server).await;
        assert_eq!(requests.len(), 1);
        assert_eq!(
            assert_signed_request(&requests[0], "GET", &path)["versionId"],
            VERSION
        );
        assert!(request_header(&requests[0], "range").is_none());
    }
}

#[tokio::test]
async fn byte_verification_rejects_unscoped_or_nonconcrete_targets() {
    let inspector = loopback_inspector("http://127.0.0.1:9", BUCKET);
    let correct = publication(NAMESPACE);
    let crossed = publication("another-namespace");
    for (publication, id) in [(&correct, ""), (&correct, "null"), (&crossed, VERSION)] {
        let error = inspector
            .verify_version_bytes(publication, id, 0, Digest::sha256(""))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ArtifactStoreErrorKind::Configuration);
    }
}

#[tokio::test]
async fn only_well_formed_native_no_such_version_qualifies_exact_absence() {
    let publication = publication(NAMESPACE);
    let path = format!("/{BUCKET}/{}", publication.object_key());
    let wrong_code =
        NO_SUCH_VERSION.replace("<Code>NoSuchVersion</Code>", "<Code>NoSuchKey</Code>");
    for (status, body, absent) in [
        ("404 Not Found", NO_SUCH_VERSION, true),
        ("404 Not Found", wrong_code.as_str(), false),
        ("404 Not Found", "NoSuchVersion", false),
        ("404 Not Found", "<Error><Code>NoSuchVersion</Code>", false),
        ("403 Forbidden", NO_SUCH_VERSION, false),
        ("416 Range Not Satisfiable", NO_SUCH_VERSION, false),
    ] {
        let (origin, server) = serve_archive_many([
            response("404 Not Found", "", &[]),
            response(status, body, &[]),
        ])
        .await;
        let observed = loopback_inspector(&origin, BUCKET)
            .observe_version(&publication, VERSION)
            .await;
        if absent {
            assert!(matches!(
                observed.unwrap(),
                S3PublicationVersionStatus::NoSuchVersion
            ));
        } else {
            assert!(
                observed.is_err(),
                "{status} with body {body} was classified as evidence"
            );
        }
        let requests = archive_request(server).await;
        assert_eq!(
            assert_signed_request(&requests[0], "HEAD", &path)["versionId"],
            VERSION
        );
        let fallback = assert_signed_request(&requests[1], "GET", &path);
        assert_eq!(fallback["versionId"], VERSION);
        assert!(
            fallback["X-Amz-SignedHeaders"]
                .split(';')
                .any(|name| name == "range")
        );
        assert_eq!(request_header(&requests[1], "range"), Some("bytes=0-0"));
    }
}

#[tokio::test]
async fn ambiguous_head_responses_never_qualify_a_version() {
    let publication = publication(NAMESPACE);
    for (status, header, classification) in [
        (
            "403 Forbidden",
            None,
            ArtifactStoreErrorKind::AuthorizationDenied,
        ),
        (
            "404 Not Found",
            Some(("x-amz-delete-marker", "true")),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            "405 Method Not Allowed",
            Some(("x-amz-delete-marker", "true")),
            ArtifactStoreErrorKind::Integrity,
        ),
        (
            "200 OK",
            Some(("x-amz-version-id", "unexpected-current-version")),
            ArtifactStoreErrorKind::Integrity,
        ),
    ] {
        let (origin, server) = serve_archive_many([response(status, "", header.as_slice())]).await;
        let error = loopback_inspector(&origin, BUCKET)
            .observe_version(&publication, VERSION)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), classification);
        let requests = archive_request(server).await;
        assert_eq!(
            assert_signed_request(
                &requests[0],
                "HEAD",
                &format!("/{BUCKET}/{}", publication.object_key())
            )["versionId"],
            VERSION
        );
    }
}

#[tokio::test]
async fn a_peer_that_never_answers_is_bounded_by_the_inspection_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let mut inspector = loopback_inspector(&origin, BUCKET);
    inspector.timeout = Duration::from_millis(250);
    let publication = publication(NAMESPACE);
    let (response, accepted) = tokio::time::timeout(TEST_TIMEOUT, async {
        tokio::join!(
            inspector.list_versions(&publication, None),
            listener.accept()
        )
    })
    .await
    .unwrap();
    let (_socket, _) = accepted.unwrap();
    let Err(error) = response else {
        panic!("stalled request was accepted");
    };
    assert_eq!(error.kind(), ArtifactStoreErrorKind::Unavailable);
}

#[test]
fn managed_coordinates_reject_legacy_and_crossed_tenant_paths() {
    let tenant = TenantId::new("managed-tenant").unwrap();
    let other_tenant = TenantId::new("other-tenant").unwrap();
    let artifact = ArtifactId::generate();
    let generation = Uuid::now_v7();
    let digest = Digest::sha256(tenant.as_str()).to_string();
    let hash = digest.strip_prefix("sha256:").unwrap();
    let key = format!("stateknot/artifacts/v2/{hash}/{artifact}/{generation}");
    assert!(S3ManagedPublication::new(NAMESPACE, &tenant, artifact, generation, &key).is_ok());
    for (tenant, key) in [
        (&other_tenant, key.as_str()),
        (&tenant, "stateknot/artifacts/v1/legacy-object"),
    ] {
        assert!(S3ManagedPublication::new(NAMESPACE, tenant, artifact, generation, key).is_err());
    }
}

#[tokio::test]
async fn an_exhausted_listing_can_be_restarted_after_a_late_write() {
    let publication = publication(NAMESPACE);
    let key = publication.object_key();
    let end = "<KeyMarker/><VersionIdMarker/><IsTruncated>false</IsTruncated>";
    let empty = list_xml(BUCKET, key, end, "");
    let late = list_xml(BUCKET, key, end, &version_xml(key, VERSION, 13));
    let (origin, server) = serve_archive_many([
        response("200 OK", &empty, &[]),
        response("200 OK", &late, &[]),
    ])
    .await;
    let inspector = loopback_inspector(&origin, BUCKET);
    let observed = inspector.list_versions(&publication, None).await.unwrap();
    assert!(observed.versions().is_empty());
    assert!(observed.next_cursor().is_none());
    let observed = inspector.list_versions(&publication, None).await.unwrap();
    assert_eq!(observed.versions()[0].version_id(), VERSION);
    let requests = archive_request(server).await;
    assert_eq!(requests.len(), 2);
}

#[tokio::test]
async fn a_streamed_error_exceeding_the_byte_budget_cannot_prove_absence() {
    let publication = publication(NAMESPACE);
    let message = "x".repeat(super::MAX_ERROR_BYTES);
    let body = format!("<Error><Code>NoSuchVersion</Code><Message>{message}</Message></Error>");
    let chunked = format!(
        "HTTP/1.1 404 Not Found\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
        body.len()
    );
    let (origin, server) =
        serve_archive_many([response("404 Not Found", "", &[]), chunked.into_bytes()]).await;
    let error = loopback_inspector(&origin, BUCKET)
        .observe_version(&publication, VERSION)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ArtifactStoreErrorKind::Integrity);
    assert_eq!(archive_request(server).await.len(), 2);
}
