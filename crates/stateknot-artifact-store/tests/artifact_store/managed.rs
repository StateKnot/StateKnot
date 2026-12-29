// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fmt::Write as _, sync::Arc};

use bytes::Bytes;
use futures_util::StreamExt as _;
use object_store::{
    ObjectStore as _, ObjectStoreExt as _,
    aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut, S3CopyIfNotExists},
    memory::InMemory,
    path::Path,
};
use reqwest::Url;
use stateknot_artifact_store::{
    AllowArtifactRead, ArtifactStoreErrorKind, ArtifactStoreOptions, StateKnotArtifactStore,
};
use stateknot_core::{AttemptId, InvocationId};
use stateknot_integrations::A2aArtifactIngestionRequest;
use stateknot_store_postgres::{ArtifactStorageLocator, PostgresStore};
use tokio::{
    io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    task::JoinHandle,
};

use super::{postgres_registration_fixture, request};

const BUCKET: &str = "stateknot-managed-publication-test";
const NAMESPACE: &str = "postgres-managed-artifact-v2";
const COPY_GUARD: &str = "x-fixture-destination-absent";

#[tokio::test]
async fn postgres_managed_artifact_publication_replays_saved_versions() {
    let Some((postgres, tenant, run_id, event_id)) = postgres_registration_fixture().await else {
        return;
    };
    reject_versionless_backend(&postgres).await;
    let fixture = ObjectFixture::start().await;
    let options = ArtifactStoreOptions::default();
    let legacy = StateKnotArtifactStore::initialize(
        fixture.backend.clone(),
        Arc::new(postgres.clone()),
        Arc::new(AllowArtifactRead),
        NAMESPACE,
        options.clone(),
    )
    .await
    .unwrap();
    let invocation_id = InvocationId::generate();
    let attempt_id = AttemptId::generate();
    let ingestion = |task_id, body| {
        request(
            tenant.clone(),
            run_id,
            invocation_id,
            attempt_id,
            event_id,
            task_id,
            body,
        )
    };
    let old_request = ingestion("task-legacy", "registered legacy bytes");
    let old = legacy.ingest_a2a(old_request.clone()).await.unwrap();
    let old_record = postgres.load_artifact(old.identity()).await.unwrap();
    assert!(
        old_record
            .locator()
            .object_key()
            .starts_with("stateknot/artifacts/v1/")
    );
    assert_eq!(old_record.locator().object_version(), None);

    fixture.state.lock().await.versioned = true;
    let managed = StateKnotArtifactStore::initialize_managed(
        fixture.backend.clone(),
        postgres.clone(),
        Arc::new(AllowArtifactRead),
        NAMESPACE,
        options,
    )
    .await
    .unwrap();
    fixture.clear_read(old_record.locator()).await;
    assert_eq!(managed.ingest_a2a(old_request).await.unwrap(), old);
    fixture.assert_replayed(old_record.locator()).await;

    let new_request = ingestion("task-managed", "registered managed bytes");
    let artifact = managed.ingest_a2a(new_request.clone()).await.unwrap();
    let record = postgres.load_artifact(artifact.identity()).await.unwrap();
    assert_eq!(record.artifact(), &artifact);
    let locator = record.locator();
    assert!(locator.object_key().starts_with("stateknot/artifacts/v2/"));
    assert!(
        locator
            .object_version()
            .is_some_and(|version| version != "null")
    );

    fixture.replace_current(locator).await;
    fixture.clear_read(locator).await;
    assert_eq!(managed.ingest_a2a(new_request).await.unwrap(), artifact);
    fixture.assert_replayed(locator).await;

    let conflict = managed
        .ingest_a2a(ingestion("task-managed", "different registration bytes"))
        .await
        .expect_err("PostgreSQL must reject a conflicting registration");
    assert_eq!(conflict.kind(), ArtifactStoreErrorKind::Integrity);
    fixture.assert_replayed(locator).await;
    reject_unversioned_final(
        &fixture,
        &managed,
        ingestion("task-versionless-final", "versioning was suspended"),
    )
    .await;
    fixture.assert_no_staging().await;
    postgres.close().await;
    println!(
        "\nSTATEKNOT_MANAGED_ARTIFACT_PUBLICATION_EVIDENCE={}",
        serde_json::json!({
            "managed_postgres_producer": true,
            "exact_version_replay": true,
            "legacy_locator_replay": true,
            "versionless_backend_rejected": true
        })
    );
}

async fn reject_unversioned_final(
    fixture: &ObjectFixture,
    managed: &StateKnotArtifactStore,
    request: A2aArtifactIngestionRequest,
) {
    fixture.state.lock().await.versioned = false;
    let error = managed
        .ingest_a2a(request)
        .await
        .expect_err("publishing requires a concrete VersionId after startup");
    assert_eq!(error.kind(), ArtifactStoreErrorKind::Configuration);
}

async fn reject_versionless_backend(postgres: &PostgresStore) {
    let objects = Arc::new(InMemory::new());
    let error = StateKnotArtifactStore::initialize_managed(
        objects.clone(),
        postgres.clone(),
        Arc::new(AllowArtifactRead),
        NAMESPACE,
        ArtifactStoreOptions::default(),
    )
    .await
    .expect_err("a backend without provider versions must fail initialization");
    assert_eq!(error.kind(), ArtifactStoreErrorKind::Configuration);
    assert!(objects.list(None).next().await.is_none());
}

struct ObjectFixture {
    backend: Arc<AmazonS3>,
    state: Arc<Mutex<FixtureState>>,
    server: JoinHandle<()>,
}

impl ObjectFixture {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let backend = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name(BUCKET)
            .with_access_key_id("fixture-access")
            .with_secret_access_key("fixture-secret")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_endpoint(endpoint)
            .with_disable_bulk_delete(true)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_copy_if_not_exists(S3CopyIfNotExists::Header(COPY_GUARD.into(), "*".into()))
            .build()
            .unwrap();
        let state = Arc::new(Mutex::new(FixtureState::default()));
        let state_for_server = state.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = Request::read(&mut socket).await;
                let response = state_for_server.lock().await.respond(request);
                socket.write_all(&response).await.unwrap();
            }
        });
        Self {
            backend: Arc::new(backend),
            state,
            server,
        }
    }

    async fn assert_replayed(&self, locator: &ArtifactStorageLocator) {
        let state = self.state.lock().await;
        let key = locator.object_key();
        assert_eq!(state.copies.get(key), Some(&1));
        let replay = state.last_read.get(key).unwrap();
        assert_eq!(replay.version.as_deref(), locator.object_version());
        assert_eq!(replay.etag.as_deref(), locator.object_etag());
    }

    async fn replace_current(&self, locator: &ArtifactStorageLocator) {
        // A new current object keeps the old version readable, so only a
        // pinned replay can verify the old bytes.
        let current = self
            .backend
            .put(
                &Path::parse(locator.object_key()).unwrap(),
                Bytes::from_static(b"different current bytes").into(),
            )
            .await
            .unwrap();
        assert_ne!(current.version.as_deref(), locator.object_version());
        assert!(current.version.is_some());
    }

    async fn assert_no_staging(&self) {
        assert!(
            self.state
                .lock()
                .await
                .objects
                .keys()
                .all(|key| !key.starts_with("stateknot/staging/"))
        );
    }

    async fn clear_read(&self, locator: &ArtifactStorageLocator) {
        assert!(
            self.state
                .lock()
                .await
                .last_read
                .remove(locator.object_key())
                .is_some()
        );
    }
}

impl Drop for ObjectFixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

struct Request {
    method: String,
    key: String,
    version: Option<String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Request {
    async fn read(socket: &mut TcpStream) -> Self {
        let mut socket = BufReader::new(socket);
        let mut line = String::new();
        assert!(socket.read_line(&mut line).await.unwrap() > 0);
        let mut request_line = line.split_whitespace();
        let method = request_line.next().unwrap().to_owned();
        let target = request_line.next().unwrap();
        let url = Url::parse(&format!("http://127.0.0.1{target}")).unwrap();
        let key = url
            .path()
            .strip_prefix(&format!("/{BUCKET}/"))
            .unwrap()
            .to_owned();
        let version = url
            .query_pairs()
            .find(|(name, _)| name == "versionId")
            .map(|(_, value)| value.into_owned());
        let mut headers = BTreeMap::new();
        loop {
            line.clear();
            assert!(socket.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
        let len = headers
            .get("content-length")
            .map_or(0, |value| value.parse().unwrap());
        assert!(len < 4096);
        let mut body = vec![0; len];
        socket.read_exact(&mut body).await.unwrap();
        Self {
            method,
            key,
            version,
            headers,
            body,
        }
    }
}

struct ObjectVersion {
    version: Option<String>,
    etag: String,
    body: Vec<u8>,
}

struct ReadLocator {
    version: Option<String>,
    etag: Option<String>,
}

#[derive(Default)]
struct FixtureState {
    versioned: bool,
    next: u64,
    objects: BTreeMap<String, Vec<ObjectVersion>>,
    copies: BTreeMap<String, usize>,
    last_read: BTreeMap<String, ReadLocator>,
}

impl FixtureState {
    fn respond(&mut self, request: Request) -> Vec<u8> {
        match request.method.as_str() {
            "PUT" => self.put(request),
            "HEAD" | "GET" => self.get(&request),
            "DELETE" => {
                self.objects.remove(&request.key);
                response("204 No Content", 0, None, &[])
            }
            _ => panic!("unexpected fixture S3 method"),
        }
    }

    fn put(&mut self, request: Request) -> Vec<u8> {
        let body = if let Some(source) = request.headers.get("x-amz-copy-source") {
            assert_eq!(
                request.headers.get(COPY_GUARD).map(String::as_str),
                Some("*")
            );
            *self.copies.entry(request.key.clone()).or_default() += 1;
            if self.objects.contains_key(&request.key) {
                return response("412 Precondition Failed", 0, None, &[]);
            }
            let source = source.strip_prefix(&format!("{BUCKET}/")).unwrap();
            self.objects[source].last().unwrap().body.clone()
        } else {
            if request
                .headers
                .get("if-none-match")
                .is_some_and(|value| value == "*")
                && self.objects.contains_key(&request.key)
            {
                return response("412 Precondition Failed", 0, None, &[]);
            }
            request.body
        };
        self.next += 1;
        let object = ObjectVersion {
            version: self
                .versioned
                .then(|| format!("fixture-version-{}", self.next)),
            etag: format!("\"fixture-etag-{}\"", self.next),
            body,
        };
        let reply = response("200 OK", 0, Some(&object), &[]);
        self.objects.entry(request.key).or_default().push(object);
        reply
    }

    fn get(&mut self, request: &Request) -> Vec<u8> {
        let etag = request.headers.get("if-match").cloned();
        if request.method == "GET" {
            self.last_read.insert(
                request.key.clone(),
                ReadLocator {
                    version: request.version.clone(),
                    etag: etag.clone(),
                },
            );
        }
        let found = self.objects.get(&request.key).and_then(|versions| {
            request.version.as_ref().map_or_else(
                || versions.last(),
                |version| {
                    versions
                        .iter()
                        .find(|object| object.version.as_ref() == Some(version))
                },
            )
        });
        let Some(object) = found else {
            return response("404 Not Found", 0, None, &[]);
        };
        if etag.is_some_and(|tag| tag != object.etag) {
            return response("412 Precondition Failed", 0, None, &[]);
        }
        let body = if request.method == "HEAD" {
            &[]
        } else {
            object.body.as_slice()
        };
        response("200 OK", object.body.len(), Some(object), body)
    }
}

fn response(status: &str, length: usize, object: Option<&ObjectVersion>, body: &[u8]) -> Vec<u8> {
    let mut headers =
        format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {length}\r\n");
    if let Some(object) = object {
        write!(
            headers,
            "Last-Modified: Wed, 09 Dec 2026 00:00:00 GMT\r\nETag: {}\r\n",
            object.etag,
        )
        .unwrap();
        if let Some(version) = &object.version {
            write!(headers, "x-amz-version-id: {version}\r\n").unwrap();
        }
    }
    headers.push_str("\r\n");
    let mut bytes = headers.into_bytes();
    bytes.extend_from_slice(body);
    bytes
}
