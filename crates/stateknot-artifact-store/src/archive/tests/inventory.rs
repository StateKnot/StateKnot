// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::{iter, num::NonZeroU64};

use reqwest::Url;
use stateknot_core::{ArtifactId, Digest};
use stateknot_store_postgres::RetiredRunArtifactInventory;

use super::{
    BODY, BUCKET, KEY, MINIMUM_RETENTION, OWNER, VERSION_ID, archive_request, loopback_verifier,
    object_response, request_header, serve_archive_many, serve_archive_once,
};
use crate::{ArtifactStoreErrorKind, S3ArchivedArtifactBinding};

#[tokio::test]
async fn verifies_empty_and_nonempty_versions_against_the_exact_inventory() {
    let mut ids = [ArtifactId::generate(), ArtifactId::generate()];
    ids.sort_unstable();
    let second_key = "tenant/run/second-artifact";
    let second_version = "other+/version=";
    let objects = [
        (ids[0], 0, Digest::sha256(b"")),
        (
            ids[1],
            u64::try_from(BODY.len()).unwrap(),
            Digest::sha256(BODY),
        ),
    ];
    let bindings = [
        S3ArchivedArtifactBinding::new(ids[0], KEY, VERSION_ID).unwrap(),
        S3ArchivedArtifactBinding::new(ids[1], second_key, second_version).unwrap(),
    ];
    let (origin, server) = serve_archive_many([
        object_response("200 OK", b"", &[("content-length", Some("0"))]),
        object_response(
            "200 OK",
            BODY,
            &[("x-amz-version-id", Some(second_version))],
        ),
    ])
    .await;
    let verifier = loopback_verifier(&origin, NonZeroU64::new(1024).unwrap());
    verifier
        .verify_locked_artifacts(
            objects.into_iter(),
            &bindings,
            MINIMUM_RETENTION.parse().unwrap(),
        )
        .await
        .unwrap();

    let requests = archive_request(server).await;
    assert_eq!(requests.len(), bindings.len());
    for (request, binding) in requests.iter().zip(&bindings) {
        let mut line = request.lines().next().unwrap().split_whitespace();
        assert_eq!(line.next(), Some("GET"));
        let target = line.next().unwrap();
        let url = Url::parse(&format!("http://127.0.0.1{target}")).unwrap();
        assert_eq!(url.path(), format!("/{BUCKET}/{}", binding.key()));
        assert!(
            url.query_pairs()
                .any(|(key, value)| { key == "versionId" && value == binding.version_id() })
        );
        assert_eq!(
            request_header(request, "x-amz-expected-bucket-owner"),
            Some(OWNER)
        );
    }
}

#[tokio::test]
async fn rejects_missing_extra_duplicate_unknown_and_disordered_bindings() {
    let mut ids = [ArtifactId::generate(), ArtifactId::generate()];
    ids.sort_unstable();
    let objects = ids.map(|id| (id, 1, Digest::sha256(b"a")));
    let first = S3ArchivedArtifactBinding::new(ids[0], KEY, VERSION_ID).unwrap();
    let second = S3ArchivedArtifactBinding::new(ids[1], KEY, VERSION_ID).unwrap();
    let unknown = S3ArchivedArtifactBinding::new(ArtifactId::generate(), KEY, VERSION_ID).unwrap();
    let verifier = loopback_verifier("http://127.0.0.1:0", NonZeroU64::new(1024).unwrap());
    for invalid in [
        vec![first.clone()],
        vec![first.clone(), second.clone(), unknown.clone()],
        vec![first.clone(), first.clone()],
        vec![first.clone(), unknown],
        vec![second, first],
    ] {
        let error = verifier
            .verify_locked_artifacts(
                objects.into_iter(),
                &invalid,
                MINIMUM_RETENTION.parse().unwrap(),
            )
            .await
            .expect_err("invalid bindings must fail before any GET");
        assert_eq!(error.kind(), ArtifactStoreErrorKind::Integrity);
    }
}

#[tokio::test]
async fn rejects_inventory_beyond_the_aggregate_byte_and_object_limits() {
    let mut ids = [ArtifactId::generate(), ArtifactId::generate()];
    ids.sort_unstable();
    let digest = Digest::sha256(b"123456");
    let objects = ids.map(|id| (id, 6, digest));
    let bindings = ids.map(|id| S3ArchivedArtifactBinding::new(id, KEY, VERSION_ID).unwrap());
    let verifier = loopback_verifier("http://127.0.0.1:0", NonZeroU64::new(10).unwrap());
    let minimum = MINIMUM_RETENTION.parse().unwrap();
    let error = verifier
        .verify_locked_artifacts(objects.into_iter(), &bindings, minimum)
        .await
        .expect_err("aggregate bytes must be checked before any GET");
    assert_eq!(error.kind(), ArtifactStoreErrorKind::PolicyDenied);

    let oversized = iter::repeat_n(
        (ids[0], 0, Digest::sha256(b"")),
        RetiredRunArtifactInventory::MAX_OBJECTS as usize + 1,
    );
    let error = verifier
        .verify_locked_artifacts(oversized, &[], minimum)
        .await
        .expect_err("the hard object limit must precede binding validation");
    assert_eq!(error.kind(), ArtifactStoreErrorKind::PolicyDenied);
}

#[tokio::test]
async fn rejects_wrong_body_even_with_valid_locked_version_metadata() {
    let id = ArtifactId::generate();
    let objects = [(
        id,
        u64::try_from(BODY.len()).unwrap(),
        Digest::sha256(b"other"),
    )];
    let bindings = [S3ArchivedArtifactBinding::new(id, KEY, VERSION_ID).unwrap()];
    let (origin, server) = serve_archive_once(object_response("200 OK", BODY, &[])).await;
    let verifier = loopback_verifier(&origin, NonZeroU64::new(1024).unwrap());
    let result = verifier
        .verify_locked_artifacts(
            objects.into_iter(),
            &bindings,
            MINIMUM_RETENTION.parse().unwrap(),
        )
        .await;
    archive_request(server).await;
    assert_eq!(
        result.expect_err("wrong SHA-256").kind(),
        ArtifactStoreErrorKind::Integrity
    );
}
