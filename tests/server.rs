//! Integration tests for tenant isolation, quotas, durable fencing and HTTP.

use atto_studio_server::{JobId, JobState, Quota, Server, ServerConfig, ServerError, TenantId};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "atto-server-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).expect("tenant")
}

fn job_id(id: &str) -> JobId {
    JobId::new(id).expect("job")
}

const TOKEN_A: &str = "tenant-a-token-0123456789";
const TOKEN_B: &str = "tenant-b-token-0123456789";

fn server() -> Server {
    let mut server = Server::new(ServerConfig::default());
    server
        .register_tenant(
            tenant("acme"),
            Quota {
                max_active_jobs: 2,
                max_total_jobs: 4,
            },
            TOKEN_A,
        )
        .expect("register a");
    server
        .register_tenant(
            tenant("globex"),
            Quota {
                max_active_jobs: 3,
                max_total_jobs: 10,
            },
            TOKEN_B,
        )
        .expect("register b");
    server
}

#[test]
fn authentication_requires_valid_bearer_token() {
    let server = server();
    assert_eq!(
        server.authenticate(None).expect_err("missing").code(),
        "unauthorized"
    );
    assert_eq!(
        server
            .authenticate(Some("Basic abc"))
            .expect_err("scheme")
            .code(),
        "unauthorized"
    );
    assert_eq!(
        server
            .authenticate(Some("Bearer wrong-token-0123456789"))
            .expect_err("wrong")
            .code(),
        "unauthorized"
    );
    assert_eq!(
        server
            .authenticate(Some(&format!("Bearer {TOKEN_A}")))
            .expect("valid"),
        tenant("acme")
    );
}

#[test]
fn tenant_registration_rejects_duplicates_and_weak_tokens() {
    let mut server = Server::new(ServerConfig::default());
    let quota = Quota {
        max_active_jobs: 1,
        max_total_jobs: 1,
    };
    assert!(server
        .register_tenant(tenant("acme"), quota, "short")
        .is_err());
    assert!(server
        .register_tenant(
            tenant("acme"),
            Quota {
                max_active_jobs: 0,
                max_total_jobs: 5
            },
            TOKEN_A
        )
        .is_err());
    server
        .register_tenant(tenant("acme"), quota, TOKEN_A)
        .expect("register");
    assert_eq!(
        server
            .register_tenant(tenant("acme"), quota, TOKEN_B)
            .expect_err("duplicate tenant")
            .code(),
        "conflict"
    );
    assert_eq!(
        server
            .register_tenant(tenant("other"), quota, TOKEN_A)
            .expect_err("duplicate token")
            .code(),
        "conflict"
    );
}

#[test]
fn submit_is_idempotent_and_conflicts_on_payload_change() {
    let server = server();
    let acme = tenant("acme");
    let (job, created) = server.submit(&acme, "key-1", "payload-a").expect("submit");
    assert!(created);
    assert_eq!(job.state, JobState::Queued);
    assert_eq!(job.epoch, 0);

    let (duplicate, created) = server.submit(&acme, "key-1", "payload-a").expect("replay");
    assert!(!created);
    assert_eq!(duplicate, job);
    assert_eq!(server.job_count(&acme).expect("count"), 1);

    assert_eq!(
        server
            .submit(&acme, "key-1", "different")
            .expect_err("conflict")
            .code(),
        "idempotency_conflict"
    );
    assert!(server.submit(&acme, "bad key", "payload").is_err());
    assert!(server.submit(&acme, "key-2", "").is_err());
    assert!(server.submit(&acme, "key-2", &"x".repeat(20_000)).is_err());
}

#[test]
fn quotas_limit_active_and_total_jobs_per_tenant() {
    let server = server();
    let acme = tenant("acme");
    let (first, _) = server.submit(&acme, "k1", "p1").expect("1");
    let (second, _) = server.submit(&acme, "k2", "p2").expect("2");
    assert_eq!(
        server
            .submit(&acme, "k3", "p3")
            .expect_err("active quota")
            .code(),
        "quota_exceeded"
    );
    // Completing a job frees an active slot.
    let lease = server.claim(&acme, &first.id).expect("claim");
    server
        .complete(&acme, &first.id, lease.epoch, "done")
        .expect("complete");
    let (third, _) = server.submit(&acme, "k3", "p3").expect("3");
    assert_eq!(
        server
            .submit(&acme, "k4", "p4")
            .expect_err("active quota again")
            .code(),
        "quota_exceeded"
    );
    let second_lease = server.claim(&acme, &second.id).expect("claim second");
    server
        .complete(&acme, &second.id, second_lease.epoch, "done")
        .expect("complete second");
    let (fourth, _) = server.submit(&acme, "k4", "p4").expect("4");
    assert_eq!(
        server
            .submit(&acme, "k5", "p5")
            .expect_err("total quota")
            .code(),
        "quota_exceeded"
    );
    assert!(server.job_count(&acme).expect("count") == 4);
    // Another tenant keeps its own quota and idempotency namespace.
    let globex = tenant("globex");
    let (other, created) = server.submit(&globex, "k1", "p1").expect("other tenant");
    assert!(created);
    assert!(
        other.id != first.id
            && other.id != second.id
            && other.id != third.id
            && other.id != fourth.id
    );
}

#[test]
fn claim_complete_and_stale_epoch_fencing() {
    let server = server();
    let acme = tenant("acme");
    let (job, _) = server.submit(&acme, "k1", "p1").expect("submit");
    let lease = server.claim(&acme, &job.id).expect("claim");
    assert_eq!(lease.epoch, 1);
    assert_eq!(
        server.get(&acme, &job.id).expect("get").state,
        JobState::Running { epoch: 1 }
    );
    assert_eq!(
        server
            .claim(&acme, &job.id)
            .expect_err("already running")
            .code(),
        "job_not_queued"
    );
    assert_eq!(
        server
            .complete(&acme, &job.id, 0, "stale")
            .expect_err("stale")
            .code(),
        "stale_lease"
    );
    let done = server
        .complete(&acme, &job.id, 1, "result")
        .expect("complete");
    assert_eq!(
        done.state,
        JobState::Succeeded {
            result: "result".into()
        }
    );
    assert_eq!(
        server
            .complete(&acme, &job.id, 1, "again")
            .expect_err("terminal")
            .code(),
        "invalid_transition"
    );
    assert!(
        server
            .claim(&acme, &job.id)
            .expect_err("terminal claim")
            .code()
            == "invalid_transition"
    );
}

#[test]
fn fail_marks_running_job_failed_and_fences_old_epochs() {
    let server = server();
    let acme = tenant("acme");
    let (job, _) = server.submit(&acme, "k1", "p1").expect("submit");
    let lease = server.claim(&acme, &job.id).expect("claim");
    assert_eq!(
        server
            .fail(&acme, &job.id, lease.epoch + 1, "boom")
            .expect_err("stale")
            .code(),
        "stale_lease"
    );
    let failed = server
        .fail(&acme, &job.id, lease.epoch, "boom")
        .expect("fail");
    assert_eq!(
        failed.state,
        JobState::Failed {
            error: "boom".into()
        }
    );
}

#[test]
fn cancellation_advances_epoch_and_fences_live_workers() {
    let server = server();
    let acme = tenant("acme");
    let (job, _) = server.submit(&acme, "k1", "p1").expect("submit");
    let lease = server.claim(&acme, &job.id).expect("claim");
    let cancelled = server.cancel(&acme, &job.id).expect("cancel");
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(cancelled.epoch, lease.epoch + 1);
    let err = server
        .complete(&acme, &job.id, lease.epoch, "late result")
        .expect_err("fenced");
    assert_eq!(
        err,
        ServerError::StaleLease {
            expected: lease.epoch + 1,
            provided: lease.epoch
        }
    );
    assert_eq!(
        server
            .cancel(&acme, &job.id)
            .expect_err("already cancelled")
            .code(),
        "invalid_transition"
    );
}

#[test]
fn cross_tenant_operations_are_not_found() {
    let server = server();
    let acme = tenant("acme");
    let globex = tenant("globex");
    let (job, _) = server
        .submit(&acme, "secret-key", "secret payload")
        .expect("submit");
    for result in [
        server.get(&globex, &job.id).map(|_| ()),
        server.claim(&globex, &job.id).map(|_| ()),
        server.complete(&globex, &job.id, 0, "x").map(|_| ()),
        server.fail(&globex, &job.id, 0, "x").map(|_| ()),
        server.cancel(&globex, &job.id).map(|_| ()),
    ] {
        assert_eq!(result.expect_err("cross tenant").code(), "not_found");
    }
    assert!(!server
        .get(&globex, &job.id)
        .expect_err("error")
        .to_string()
        .contains("secret"));
    assert_eq!(
        server
            .get(&acme, &job_id("job-999"))
            .expect_err("missing")
            .code(),
        "not_found"
    );
    assert_eq!(server.job_count(&globex).expect("count"), 0);
}

#[test]
fn durable_jobs_recover_and_fence_interrupted_workers() {
    let dir = temp_dir("durable");
    let path = dir.join("jobs.jsonl");
    let acme = tenant("acme");
    let quota = Quota {
        max_active_jobs: 5,
        max_total_jobs: 20,
    };
    let (j1, j2, j3) = {
        let mut server = Server::with_journal(ServerConfig::default(), &path).expect("open");
        server
            .register_tenant(acme.clone(), quota, TOKEN_A)
            .expect("register");
        let (j1, _) = server.submit(&acme, "k1", "one").expect("j1");
        let (j2, _) = server.submit(&acme, "k2", "two").expect("j2");
        let (j3, _) = server.submit(&acme, "k3", "three").expect("j3");
        let lease2 = server.claim(&acme, &j2.id).expect("claim j2");
        assert_eq!(lease2.epoch, 1);
        let lease3 = server.claim(&acme, &j3.id).expect("claim j3");
        server
            .complete(&acme, &j3.id, lease3.epoch, "finished")
            .expect("complete j3");
        (j1, j2, j3)
    };
    // The process "crashed" while j2 was running at epoch 1.
    let mut recovered = Server::with_journal(ServerConfig::default(), &path).expect("recover");
    recovered
        .register_tenant(acme.clone(), quota, TOKEN_A)
        .expect("register");
    assert_eq!(
        recovered.get(&acme, &j1.id).expect("j1").state,
        JobState::Queued
    );
    let recovered_j2 = recovered.get(&acme, &j2.id).expect("j2");
    assert_eq!(recovered_j2.state, JobState::Queued);
    assert_eq!(recovered_j2.epoch, 2);
    assert_eq!(
        recovered.get(&acme, &j3.id).expect("j3").state,
        JobState::Succeeded {
            result: "finished".into()
        }
    );
    // The pre-crash worker's lease is fenced.
    let err = recovered
        .complete(&acme, &j2.id, 1, "old worker")
        .expect_err("fenced");
    assert_eq!(
        err,
        ServerError::StaleLease {
            expected: 2,
            provided: 1
        }
    );
    // Idempotency survives the restart.
    let (replayed, created) = recovered.submit(&acme, "k1", "one").expect("replay");
    assert!(!created);
    assert_eq!(replayed.id, j1.id);
    assert_eq!(
        recovered
            .submit(&acme, "k1", "changed")
            .expect_err("conflict")
            .code(),
        "idempotency_conflict"
    );
    // New jobs continue the id sequence.
    let (j4, created) = recovered.submit(&acme, "k4", "four").expect("j4");
    assert!(created);
    assert_eq!(j4.id.as_str(), "job-4");
    // The requeued job can be claimed at the new epoch and completed.
    let lease = recovered.claim(&acme, &j2.id).expect("re-claim");
    assert_eq!(lease.epoch, 3);
    assert!(recovered
        .complete(&acme, &j2.id, lease.epoch, "new worker")
        .is_ok());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn journal_ignores_truncated_tail_and_rejects_corruption() {
    let dir = temp_dir("journal");
    let path = dir.join("jobs.jsonl");
    {
        let mut server = Server::with_journal(ServerConfig::default(), &path).expect("open");
        server
            .register_tenant(
                tenant("acme"),
                Quota {
                    max_active_jobs: 2,
                    max_total_jobs: 10,
                },
                TOKEN_A,
            )
            .expect("register");
        server.submit(&tenant("acme"), "k1", "p1").expect("submit");
    }
    let mut bytes = std::fs::read(&path).expect("read");
    bytes.extend_from_slice(b"{\"record\":\"submitted\",\"job\":{\"id\":\"job-");
    std::fs::write(&path, &bytes).expect("write tail");
    let recovered = Server::with_journal(ServerConfig::default(), &path).expect("tail ok");
    assert_eq!(recovered.job_count(&tenant("acme")).expect("count"), 1);

    bytes.extend_from_slice(b"garbage}\n{\"record\":\"cancelled\",\"tenant\":\"acme\",\"job_id\":\"job-1\",\"epoch\":1}\n");
    std::fs::write(&path, &bytes).expect("write corrupt");
    assert_eq!(
        Server::with_journal(ServerConfig::default(), &path)
            .expect_err("corrupt")
            .code(),
        "journal_corrupt"
    );
    std::fs::remove_dir_all(&dir).ok();
}

fn auth(token: &str) -> Vec<(String, String)> {
    vec![("authorization".to_owned(), format!("Bearer {token}"))]
}

fn json_body(value: serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(&value).expect("json")
}

#[test]
fn http_routes_enforce_auth_isolation_and_bounds() {
    let server = server();
    let health = server.handle_http("GET", "/health", &[], &[]);
    assert_eq!(health.status, 200);
    assert_eq!(
        health.json().expect("json")["status"],
        serde_json::Value::String("ok".into())
    );

    let unauthorized = server.handle_http("POST", "/v1/jobs", &[], b"{}");
    assert_eq!(unauthorized.status, 401);
    assert_eq!(
        unauthorized.json().expect("json")["error"],
        serde_json::Value::String("unauthorized".into())
    );

    let mut headers = auth(TOKEN_A);
    headers.push(("idempotency-key".into(), "http-key-1".into()));
    let body = json_body(serde_json::json!({"payload": "task"}));
    let created = server.handle_http("POST", "/v1/jobs", &headers, &body);
    assert_eq!(created.status, 201);
    let created_json = created.json().expect("json");
    assert_eq!(created_json["created"], serde_json::Value::Bool(true));
    let id = created_json["job"]["id"].as_str().expect("id").to_owned();

    let duplicate = server.handle_http("POST", "/v1/jobs", &headers, &body);
    assert_eq!(duplicate.status, 200);
    assert_eq!(
        duplicate.json().expect("json")["created"],
        serde_json::Value::Bool(false)
    );

    // Tenant B cannot read tenant A's job.
    let path = format!("/v1/jobs/{id}");
    let cross = server.handle_http("GET", &path, &auth(TOKEN_B), &[]);
    assert_eq!(cross.status, 404);
    assert_eq!(
        cross.json().expect("json")["error"],
        serde_json::Value::String("not_found".into())
    );
    let fetched = server.handle_http("GET", &path, &auth(TOKEN_A), &[]);
    assert_eq!(fetched.status, 200);

    let claim_path = format!("/v1/jobs/{id}/claim");
    let claim = server.handle_http("POST", &claim_path, &auth(TOKEN_A), &[]);
    assert_eq!(claim.status, 200);
    let epoch = claim.json().expect("json")["lease"]["epoch"]
        .as_u64()
        .expect("epoch");
    assert_eq!(epoch, 1);

    let complete_path = format!("/v1/jobs/{id}/complete");
    let stale = server.handle_http(
        "POST",
        &complete_path,
        &auth(TOKEN_A),
        &json_body(serde_json::json!({"epoch": epoch - 1, "result": "x"})),
    );
    assert_eq!(stale.status, 409);
    assert_eq!(
        stale.json().expect("json")["error"],
        serde_json::Value::String("stale_lease".into())
    );
    let completed = server.handle_http(
        "POST",
        &complete_path,
        &auth(TOKEN_A),
        &json_body(serde_json::json!({"epoch": epoch, "result": "ok"})),
    );
    assert_eq!(completed.status, 200);
    assert_eq!(
        completed.json().expect("json")["job"]["state"]["state"],
        serde_json::Value::String("succeeded".into())
    );

    let cancel_path = format!("/v1/jobs/{id}/cancel");
    assert_eq!(
        server
            .handle_http("POST", &cancel_path, &auth(TOKEN_A), &[])
            .status,
        409
    );
    let bad_body = server.handle_http("POST", "/v1/jobs", &headers, b"not json");
    assert_eq!(bad_body.status, 400);
    let too_large = server.handle_http(
        "POST",
        "/v1/jobs",
        &headers,
        &vec![b'x'; atto_studio_server::MAX_BODY_BYTES + 1],
    );
    assert_eq!(too_large.status, 413);
    assert_eq!(
        server
            .handle_http("GET", "/nope", &auth(TOKEN_A), &[])
            .status,
        404
    );
}

fn raw_request(addr: std::net::SocketAddr, request: &[u8]) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("timeout");
    stream.write_all(request).expect("write");
    stream.flush().expect("flush");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read");
    let text = String::from_utf8_lossy(&response).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
        .unwrap_or_default();
    (status, body)
}

#[test]
fn tcp_server_handles_requests_and_bounds_headers() {
    let server = server();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let stop = Arc::new(AtomicBool::new(false));
    let stop_thread = stop.clone();
    let handle = std::thread::spawn(move || {
        let _ = server.serve(&listener, stop_thread);
    });

    let health = raw_request(
        addr,
        b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(health.0, 200);
    assert!(health.1.contains("\"ok\""));

    let body = r#"{"payload":"over-the-wire"}"#;
    let request = format!(
        "POST /v1/jobs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN_A}\r\nIdempotency-Key: tcp-1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let created = raw_request(addr, request.as_bytes());
    assert_eq!(created.0, 201);
    assert!(created.1.contains("\"created\":true"));

    let unauthorized = raw_request(
        addr,
        b"POST /v1/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
    );
    assert_eq!(unauthorized.0, 401);

    // Oversized header block is rejected without reading unbounded data.
    let mut huge = b"GET /health HTTP/1.1\r\nX-Big: ".to_vec();
    huge.extend(std::iter::repeat(b'a').take(20_000));
    huge.extend_from_slice(b"\r\n\r\n");
    let rejected = raw_request(addr, &huge);
    assert_eq!(rejected.0, 400);

    stop.store(true, Ordering::SeqCst);
    let _ = handle.join();
}
