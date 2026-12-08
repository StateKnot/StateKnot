// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
};
use tower_service::Service as _;

fn options() -> AgentHttpSseOptions {
    AgentHttpSseOptions::new(
        1,
        Duration::from_secs(5),
        Duration::from_millis(50),
        Duration::from_millis(100),
    )
    .unwrap()
}
async fn streaming_server(f: &Fixture) -> Server {
    streaming_server_with(f, options()).await
}
async fn streaming_server_with(f: &Fixture, streams: AgentHttpSseOptions) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let options = AgentHttpOptions::loopback(address.port())
        .unwrap()
        .with_limits(262_144, 2_097_152, 1)
        .unwrap()
        .with_deadline(Duration::from_secs(1))
        .unwrap()
        .with_sse(streams);
    let http = AgentHttpService::new(f.service.clone(), f.auth.clone(), options);
    let router = http.router();
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    Server {
        url: format!("http://{address}"),
        http,
        task,
    }
}
fn get(server: &Server, run: RunId) -> reqwest::RequestBuilder {
    client()
        .get(format!("{}/v1/agent-runs/{run}/events", server.url))
        .bearer_auth(TOKEN)
        .header("accept", "text/event-stream")
}
struct Events {
    response: reqwest::Response,
    buffer: String,
}
impl Events {
    async fn open(request: reqwest::RequestBuilder) -> Self {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        assert_eq!(
            response.headers()["cache-control"],
            "private, no-store, no-transform"
        );
        assert_eq!(response.headers()["x-accel-buffering"], "no");
        Self {
            response,
            buffer: String::new(),
        }
    }
    async fn next(&mut self, kind: &str) -> (Option<String>, Value) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(frame) = take_frame(&mut self.buffer, kind) {
                    assert!(!frame.contains("never-log"));
                    let id = frame
                        .lines()
                        .find_map(|line| line.strip_prefix("id: "))
                        .map(str::to_owned);
                    let data = frame
                        .lines()
                        .find_map(|line| line.strip_prefix("data: "))
                        .unwrap();
                    return (id, serde_json::from_str(data).unwrap());
                }
                let chunk = self.response.chunk().await.unwrap().unwrap_or_else(|| {
                    panic!("stream ended waiting for {kind}; buffered: {}", self.buffer)
                });
                self.buffer.push_str(std::str::from_utf8(&chunk).unwrap());
                assert!(self.buffer.len() <= 8_388_608);
            }
        })
        .await
        .unwrap()
    }
}

// Snapshot and activity are independently observed. Retain unmatched complete
// frames: a journal append can be seen before its newer lifecycle snapshot.
fn take_frame(buffer: &mut String, kind: &str) -> Option<String> {
    let prefix = format!("event: {kind}\n");
    let mut offset = 0;
    for frame in buffer.split_inclusive("\n\n") {
        if !frame.ends_with("\n\n") {
            break;
        }
        let end = offset + frame.len();
        if frame.starts_with(&prefix) {
            return Some(buffer.drain(offset..end).collect());
        }
        offset = end;
    }
    None
}

#[test]
fn event_reader_preserves_activity_before_or_after_independent_snapshot() {
    let activity = "event: activity\nid: exact-cursor\ndata: {\"sequence\":\"2\"}\n\n";
    let snapshot = "event: snapshot\ndata: {\"status\":\"cancellation_requested\"}\n\n";
    for mut buffer in [
        format!("{activity}{snapshot}"),
        format!("{snapshot}{activity}"),
    ] {
        assert_eq!(
            take_frame(&mut buffer, "snapshot").as_deref(),
            Some(snapshot)
        );
        assert_eq!(
            take_frame(&mut buffer, "activity").as_deref(),
            Some(activity)
        );
        assert!(buffer.is_empty());
    }
    let mut partial = snapshot.trim_end_matches('\n').to_owned();
    assert!(take_frame(&mut partial, "snapshot").is_none());
    partial.push_str("\n\n");
    assert_eq!(
        take_frame(&mut partial, "snapshot").as_deref(),
        Some(snapshot)
    );
}
async fn admit(f: &Fixture) -> RunId {
    let input = f.submission();
    f.service
        .submit(
            f.caller.clone(),
            &input.submission_key,
            &input.agent,
            input.request,
        )
        .await
        .unwrap()
        .snapshot()
        .provenance()
        .run_id()
}
fn encoded(head: &JournalHead) -> String {
    format!(
        "sk1.{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(head).unwrap())
    )
}

async fn complete_retirement_fixture(f: &Fixture, run: RunId) {
    let lease = f
        .store
        .claim_lease(f.caller.tenant_id(), run, AttemptId::generate())
        .await
        .unwrap();
    let driver = DurableAgentLoop::new(
        f.store.clone(),
        f.executable.clone(),
        execution_evidence::evidence(f),
        DurableGraphDriverOptions::default(),
        DurableGraphLifecycleOptions::default(),
    )
    .unwrap();
    let done = driver
        .run(lease.lease().fence().clone(), CancellationSignal::never())
        .await
        .unwrap();
    assert!(matches!(
        done.outcome(),
        AgentLoopOutcome::Succeeded(BarrierCommitOutcome::Committed { .. })
    ));
}

struct RetirementSession {
    child: Child,
    commands: ChildStdin,
    results: Lines<BufReader<ChildStdout>>,
}

fn decode_url_component(component: &str) -> String {
    // Preserve literal query separators and plus signs while decoding existing URL escapes.
    let encoded = component
        .replace('+', "%2B")
        .replace('&', "%26")
        .replace('#', "%23");
    let url = reqwest::Url::parse(&format!("https://localhost/?field={encoded}")).unwrap();
    url.query_pairs().next().unwrap().1.into_owned()
}

impl RetirementSession {
    fn open(tenant: &TenantId, run: RunId) -> Self {
        let url =
            reqwest::Url::parse(&std::env::var("STATEKNOT_TEST_DATABASE_URL").unwrap()).unwrap();
        let host = url
            .host_str()
            .expect("fixture PostgreSQL host")
            .trim_matches(['[', ']']);
        let mut child = Command::new("psql")
            .args([
                "--no-psqlrc",
                "--no-password",
                "--quiet",
                "--tuples-only",
                "--no-align",
            ])
            .arg("--set=ON_ERROR_STOP=1")
            .arg(format!("--set=tenant={tenant}"))
            .arg(format!("--set=run={run}"))
            .arg(format!("--set=policy={}", EventId::generate()))
            .arg(format!("--set=retirement={}", EventId::generate()))
            .env_remove("PGSERVICE")
            .env_remove("PGHOSTADDR")
            .env_remove("PGOPTIONS")
            .env("PGHOST", host)
            .env("PGPORT", url.port().unwrap_or(5432).to_string())
            .env(
                "PGDATABASE",
                decode_url_component(url.path().trim_start_matches('/')),
            )
            .env("PGUSER", decode_url_component(url.username()))
            .env(
                "PGPASSWORD",
                decode_url_component(url.password().unwrap_or_default()),
            )
            .env("PGSSLMODE", "disable")
            .env("PGCONNECT_TIMEOUT", "5")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("Run retirement HTTP qualification requires psql on PATH");
        let commands = child.stdin.take().unwrap();
        let results = BufReader::new(child.stdout.take().unwrap()).lines();
        Self {
            child,
            commands,
            results,
        }
    }

    async fn expect(&mut self, sql: &str, expected: &str) {
        let line = tokio::time::timeout(Duration::from_secs(10), async {
            self.commands.write_all(sql.as_bytes()).await.unwrap();
            self.results.next_line().await.unwrap()
        })
        .await
        .expect("bounded psql retirement exchange");
        assert_eq!(line.as_deref(), Some(expected));
    }

    async fn finish(mut self) {
        drop(self.commands);
        let status = tokio::time::timeout(Duration::from_secs(5), self.child.wait())
            .await
            .expect("psql retirement session must exit")
            .unwrap();
        assert!(status.success(), "psql retirement session failed: {status}");
    }
}

async fn retire_after_visible_observation(
    session: &mut RetirementSession,
    server: &Server,
    key: &AgentSubmissionKey,
    run: RunId,
) {
    session.expect(r"
SET statement_timeout='5s';
SET lock_timeout='5s';
SELECT (stateknot.put_run_retention_policy(:'tenant', :'policy'::uuid, 0, 0)).revision AS policy_revision \gset
BEGIN;
SELECT (stateknot.retire_run(:'tenant', :'run'::uuid, :'retirement'::uuid, :policy_revision)).policy_revision AS retired_revision \gset
\echo retirement_prepared
", "retirement_prepared").await;
    // A separate HTTP transaction sees the terminal snapshot until the operator commits.
    let response = client()
        .get(format!("{}/v1/agent-runs/{run}", server.url))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(snapshot(response, 200).await.status(), RunStatus::Succeeded);
    let lookup = post(
        server,
        "/v1/agent-runs/lookup",
        &AgentHttpLookup {
            submission_key: key.clone(),
        },
    )
    .send()
    .await
    .unwrap();
    assert_eq!(snapshot(lookup, 200).await.provenance().run_id(), run);
    session
        .expect(
            "COMMIT;\n\\echo retirement_committed\n",
            "retirement_committed",
        )
        .await;
}

async fn retired_agent_requests_are_hidden(
    f: &Fixture,
    server: &Server,
    submission: &AgentHttpSubmission,
    run: RunId,
    cursor: &str,
) {
    let mut conflicting = submission.clone();
    conflicting.request = AgentRequest::new(
        f.schema.clone(),
        bounded(json!({"value": 2})),
        BudgetLimits::empty(),
    );
    for request in [
        client()
            .get(format!("{}/v1/agent-runs/{run}", server.url))
            .bearer_auth(TOKEN),
        post(
            server,
            "/v1/agent-runs/lookup",
            &AgentHttpLookup {
                submission_key: submission.submission_key.clone(),
            },
        ),
        post(server, "/v1/agent-runs", submission),
        post(server, "/v1/agent-runs", &conflicting),
        post(
            server,
            &format!("/v1/agent-runs/{run}/cancellation"),
            &AgentCancellationIds::generate(),
        ),
        get(server, run),
        get(server, run).header("last-event-id", cursor),
    ] {
        error(request.send().await.unwrap(), 404, "not_found").await;
    }
    let other_tenant = replace_header(
        get(server, run),
        "authorization",
        "Bearer other-tenant-fixture",
    );
    error(other_tenant.send().await.unwrap(), 403, "denied").await;
}

#[tokio::test]
async fn postgres_retirement_hides_agent_reads_and_sse_without_reopening_submission() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let streams = AgentHttpSseOptions::new(
        1,
        Duration::from_secs(15),
        Duration::from_millis(50),
        Duration::from_millis(100),
    )
    .unwrap();
    let server = streaming_server_with(&f, streams).await;
    let submission = f.submission();
    let accepted = snapshot(
        post(&server, "/v1/agent-runs", &submission)
            .send()
            .await
            .unwrap(),
        201,
    )
    .await;
    let run = accepted.provenance().run_id();
    Box::pin(complete_retirement_fixture(&f, run)).await;
    let saved = f
        .store
        .load_agent_submission(f.caller.tenant_id(), &submission.submission_key)
        .await
        .unwrap();
    let journal = f
        .store
        .load_journal_page(
            f.caller.tenant_id(),
            run,
            None,
            JournalPageSize::new(64).unwrap(),
        )
        .await
        .unwrap();
    assert!(!journal.has_more() && !journal.events().is_empty());
    let original_head = journal.events().last().unwrap().head();

    let mut live = Events::open(get(&server, run)).await;
    assert_eq!(
        live.next("snapshot").await.1["snapshot"]["status"],
        "succeeded"
    );
    for event in journal.events() {
        let (cursor, _) = live.next("activity").await;
        assert_eq!(cursor, Some(encoded(&event.head())));
    }
    let mut retirement = RetirementSession::open(f.caller.tenant_id(), run);
    Box::pin(retire_after_visible_observation(
        &mut retirement,
        &server,
        &submission.submission_key,
        run,
    ))
    .await;
    let (cursor, error) = live.next("error").await;
    assert!(cursor.is_none());
    assert_eq!(error["error"]["code"], "agent_http.not_found");
    assert!(!live.buffer.contains("event: snapshot") && !live.buffer.contains("event: activity"));
    assert!(
        tokio::time::timeout(Duration::from_secs(5), live.response.chunk())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    drop(live);
    Box::pin(retired_agent_requests_are_hidden(
        &f,
        &server,
        &submission,
        run,
        &encoded(&original_head),
    ))
    .await;

    let retained = f
        .store
        .load_agent_submission(f.caller.tenant_id(), &submission.submission_key)
        .await
        .unwrap();
    assert_eq!(retained.submission_digest(), saved.submission_digest());
    let retained_run = retained.admission().run();
    assert_eq!(retained_run.lifecycle().provenance().run_id(), run);
    assert_eq!(retained_run.journal_head(), Some(&original_head));
    retirement
        .expect(
            r"
SELECT count(*) AS run_count FROM stateknot.runs WHERE tenant_id=:'tenant' \gset
\echo :run_count
",
            "1",
        )
        .await;
    assert_eq!(f.node_calls.load(Ordering::SeqCst), 1);
    drop(server);
    retirement.finish().await;
    f.store.close().await;
    println!(
        "\nSTATEKNOT_RUN_RETIREMENT_HTTP_EVIDENCE=visible_before_commit;hidden_reads_and_sse;reserved_submission;retained_journal"
    );
}

#[tokio::test]
async fn postgres_sse_replays_across_process_restart_and_live_updates() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let run = admit(&f).await;
    let s = streaming_server(&f).await;
    let mut events = Events::open(get(&s, run)).await;
    let (id, view) = events.next("snapshot").await;
    assert!(id.is_none());
    assert_eq!(view["snapshot"]["status"], "active");
    let (first, activity) = events.next("activity").await;
    assert_eq!(activity.as_object().unwrap().len(), 2);
    assert_eq!(activity["sequence"], "1");
    let first = first.unwrap();
    // JSON capacity remains available while the separate SSE capacity is held.
    error(get(&s, run).send().await.unwrap(), 429, "overloaded").await;
    let cancellation = AgentCancellationIds::generate();
    snapshot(
        post(
            &s,
            &format!("/v1/agent-runs/{run}/cancellation"),
            &cancellation,
        )
        .send()
        .await
        .unwrap(),
        202,
    )
    .await;
    let (_, changed) = events.next("snapshot").await;
    assert_eq!(changed["snapshot"]["status"], "cancellation_requested");
    let (second, activity) = events.next("activity").await;
    assert_eq!(activity["sequence"], "2");
    let second = second.unwrap();
    drop(events);
    drop(s);
    // A new OS process reconstructs the pool, registries, policy and ingress.
    let output = tokio::time::timeout(
        Duration::from_secs(45),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "sse::postgres_sse_restart_child",
                "--nocapture",
            ])
            .env("STATEKNOT_SSE_CHILD_TENANT", f.caller.tenant_id().as_str())
            .env("STATEKNOT_SSE_CHILD_RUN", run.to_string())
            .env("STATEKNOT_SSE_CHILD_CURSOR", &first)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .contains(&format!("STATEKNOT_SSE_CHILD_CURSOR={second}"))
    );
    assert_eq!(f.node_calls.load(Ordering::SeqCst), 0);
    println!(
        "\nSTATEKNOT_AGENT_SSE_EVIDENCE=exact_process_restart_suffix;live_cancellation;separate_capacity;no_inline_dispatch"
    );
}

#[tokio::test]
#[ignore = "subprocess-only SSE restart fixture"]
async fn postgres_sse_restart_child() {
    let f = Fixture::for_tenant(
        std::env::var("STATEKNOT_SSE_CHILD_TENANT")
            .unwrap()
            .parse()
            .unwrap(),
    )
    .await
    .unwrap();
    let run = std::env::var("STATEKNOT_SSE_CHILD_RUN")
        .unwrap()
        .parse()
        .unwrap();
    let s = streaming_server(&f).await;
    let mut events = Events::open(get(&s, run).header(
        "last-event-id",
        std::env::var("STATEKNOT_SSE_CHILD_CURSOR").unwrap(),
    ))
    .await;
    assert!(events.next("snapshot").await.0.is_none());
    let (id, activity) = events.next("activity").await;
    assert_eq!(activity["sequence"], "2");
    println!("\nSTATEKNOT_SSE_CHILD_CURSOR={}", id.unwrap());
}

#[tokio::test]
async fn postgres_sse_rejects_hostile_cursors_and_rechecks_authority() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let run = admit(&f).await;
    let s = streaming_server(&f).await;
    let head = f
        .store
        .load_journal_page(
            f.caller.tenant_id(),
            run,
            None,
            JournalPageSize::new(1).unwrap(),
        )
        .await
        .unwrap()
        .next_cursor()
        .unwrap();
    for invalid in ["bad".to_owned(), "x".repeat(1025)] {
        error(
            get(&s, run)
                .header("last-event-id", invalid)
                .send()
                .await
                .unwrap(),
            400,
            "invalid_request",
        )
        .await;
    }
    error(
        get(&s, run)
            .header("last-event-id", "bad")
            .header("last-event-id", "bad")
            .send()
            .await
            .unwrap(),
        400,
        "invalid_request",
    )
    .await;
    error(
        replace_header(get(&s, run), "accept", "application/json")
            .send()
            .await
            .unwrap(),
        406,
        "not_acceptable",
    )
    .await;
    error(
        get(&s, run).body("x").send().await.unwrap(),
        400,
        "invalid_request",
    )
    .await;
    for altered in [
        JournalHead::new(
            head.tenant_id().clone(),
            RunId::generate(),
            head.sequence(),
            head.event_id(),
            head.recorded_at(),
            head.digest(),
        ),
        JournalHead::new(
            head.tenant_id().clone(),
            run,
            JournalSequence::new(2).unwrap(),
            head.event_id(),
            head.recorded_at(),
            head.digest(),
        ),
        JournalHead::new(
            head.tenant_id().clone(),
            run,
            head.sequence(),
            head.event_id(),
            head.recorded_at(),
            Digest::sha256(b"tampered"),
        ),
        JournalHead::new(
            TenantId::new("other").unwrap(),
            run,
            head.sequence(),
            head.event_id(),
            head.recorded_at(),
            head.digest(),
        ),
    ] {
        error(
            get(&s, run)
                .header("last-event-id", encoded(&altered))
                .send()
                .await
                .unwrap(),
            409,
            "invalid_cursor",
        )
        .await;
    }
    error(
        replace_header(
            get(&s, RunId::generate()),
            "authorization",
            "Bearer other-tenant-fixture",
        )
        .send()
        .await
        .unwrap(),
        403,
        "denied",
    )
    .await;
    let mut events = Events::open(get(&s, run).header("last-event-id", encoded(&head))).await;
    events.next("snapshot").await;
    f.auth.revoked.store(true, Ordering::SeqCst);
    let (id, failure) = events.next("error").await;
    assert!(id.is_none());
    assert_eq!(failure["error"]["code"], "agent_http.unauthenticated");
    drop(events);
    f.auth.revoked.store(false, Ordering::SeqCst);
    let mut events = Events::open(get(&s, run)).await;
    events.next("snapshot").await;
    f.denied.store(true, Ordering::SeqCst);
    assert_eq!(
        events.next("error").await.1["error"]["code"],
        "agent_http.denied"
    );
    drop(events);
    f.store.close().await;
    error(
        get(&s, run)
            .header("last-event-id", encoded(&head))
            .send()
            .await
            .unwrap(),
        403,
        "denied",
    )
    .await;
    f.denied.store(false, Ordering::SeqCst);
    error(get(&s, run).send().await.unwrap(), 503, "unavailable").await;
}

#[tokio::test]
async fn postgres_sse_unpolled_body_releases_permit_and_shutdown_is_bounded() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let run = admit(&f).await;
    let request = || {
        Request::builder()
            .uri(format!("/v1/agent-runs/{run}/events"))
            .header("host", "localhost:1234")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("accept", "text/event-stream")
            .body(axum::body::Body::empty())
            .unwrap()
    };
    let disabled = AgentHttpService::new(
        f.service.clone(),
        f.auth.clone(),
        AgentHttpOptions::loopback(1234).unwrap(),
    );
    assert_eq!(
        disabled.router().call(request()).await.unwrap().status(),
        404
    );
    let tiny = AgentHttpService::new(
        f.service.clone(),
        f.auth.clone(),
        AgentHttpOptions::loopback(1234)
            .unwrap()
            .with_limits(262_144, 1024, 1)
            .unwrap()
            .with_sse(options()),
    );
    for _ in 0..2 {
        let rejected = tiny.router().call(request()).await.unwrap();
        assert_eq!(rejected.status(), 500); // Never commit SSE 200 with an oversized first batch.
        let value: Value = serde_json::from_slice(
            &axum::body::to_bytes(rejected.into_body(), 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(value["error"]["code"], "agent_http.response_too_large");
    }
    let config = AgentHttpOptions::loopback(1234)
        .unwrap()
        .with_deadline(Duration::from_secs(1))
        .unwrap()
        .with_sse(options());
    let http = AgentHttpService::new(f.service.clone(), f.auth.clone(), config);
    let mut router = http.router();
    let unpolled = router.call(request()).await.unwrap();
    assert_eq!(unpolled.status(), 200);
    assert_eq!(router.call(request()).await.unwrap().status(), 429);
    // Keep the body alive and NEVER poll it: the queue itself must time out.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let next = router.call(request()).await.unwrap();
    assert_eq!(next.status(), 200);
    drop(next);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let active = router.call(request()).await.unwrap();
    assert_eq!(active.status(), 200);
    http.shutdown();
    let bytes = tokio::time::timeout(
        Duration::from_secs(1),
        axum::body::to_bytes(active.into_body(), 4_194_304),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!bytes.is_empty());
    assert_eq!(router.call(request()).await.unwrap().status(), 503);
    drop(unpolled);
}

#[tokio::test]
async fn postgres_sse_observes_quarantine_without_revision_change_and_expires() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let run = admit(&f).await;
    let s = streaming_server_with(
        &f,
        AgentHttpSseOptions::new(
            1,
            Duration::from_secs(1),
            Duration::from_millis(50),
            Duration::from_millis(100),
        )
        .unwrap(),
    )
    .await;
    let mut events = Events::open(get(&s, run)).await;
    let (_, first) = events.next("snapshot").await;
    let (id, _) = events.next("activity").await;
    let head: JournalHead = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(id.unwrap().strip_prefix("sk1.").unwrap())
            .unwrap(),
    )
    .unwrap();
    f.store
        .quarantine_run(
            RunQuarantineRequest::new(
                f.caller.tenant_id().clone(),
                run,
                QuarantineId::generate(),
                JournalExpectation::exact(head),
                RunQuarantineCause::ProjectionMismatch,
                RunQuarantineComponent::new("fixture.quarantine").unwrap(),
                Digest::sha256(b"never-log-private-evidence"),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (id, changed) = events.next("snapshot").await;
    assert!(id.is_none());
    assert_eq!(
        changed["snapshot"]["revision"],
        first["snapshot"]["revision"]
    );
    assert_eq!(changed["snapshot"]["quarantined"], true);
    // A full queue may suppress the best-effort error; bounded EOF is mandatory.
    tokio::time::timeout(Duration::from_secs(3), events.response.bytes())
        .await
        .unwrap()
        .unwrap();
    let mut fresh = Events::open(get(&s, run)).await;
    fresh.next("snapshot").await;
    f.auth.block.store(true, Ordering::SeqCst);
    // A blocked verifier cannot extend the connection's absolute lifetime.
    tokio::time::timeout(Duration::from_secs(3), f.auth.entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), fresh.response.bytes())
        .await
        .unwrap()
        .unwrap();
}
