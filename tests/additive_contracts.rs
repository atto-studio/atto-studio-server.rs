//! Additive contract tests for `atto-studio-server` (public API only).

use atto_studio_server::{JobState, Quota, Server, ServerConfig, ServerError, TenantId};

const TOKEN: &str = "server-token-additive-0123456789";

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).expect("tenant")
}

fn server_with_tenant() -> Server {
    let mut server = Server::new(ServerConfig::default());
    server
        .register_tenant(
            tenant("acme"),
            Quota {
                max_active_jobs: 2,
                max_total_jobs: 10,
            },
            TOKEN,
        )
        .expect("register tenant");
    server
}

#[test]
fn ids_and_quotas_validate_bounds() {
    assert!(TenantId::new("acme").is_ok());
    assert!(TenantId::new("").is_err());
    assert!(TenantId::new("bad tenant").is_err());
    assert!(TenantId::new("x".repeat(65)).is_err());
    Quota {
        max_active_jobs: 1,
        max_total_jobs: 1,
    }
    .validate()
    .expect("quota");
    assert!(Quota {
        max_active_jobs: 0,
        max_total_jobs: 1,
    }
    .validate()
    .is_err());
    assert!(Quota {
        max_active_jobs: 5,
        max_total_jobs: 2,
    }
    .validate()
    .is_err());
}

#[test]
fn submit_is_idempotent_and_conflicts_on_different_payload() {
    let server = server_with_tenant();
    let (job, created) = server
        .submit(&tenant("acme"), "key-1", "payload")
        .expect("submit");
    assert!(created);
    assert_eq!(job.state, JobState::Queued);
    let (again, created_again) = server
        .submit(&tenant("acme"), "key-1", "payload")
        .expect("resubmit");
    assert!(!created_again);
    assert_eq!(again.id, job.id);
    assert!(matches!(
        server.submit(&tenant("acme"), "key-1", "different"),
        Err(ServerError::IdempotencyConflict)
    ));
    assert!(server.submit(&tenant("acme"), "", "payload").is_err());
    assert!(server.submit(&tenant("acme"), "key-2", "").is_err());
}

#[test]
fn claim_complete_flow_fences_stale_epochs() {
    let server = server_with_tenant();
    let (job, _) = server
        .submit(&tenant("acme"), "key-1", "work")
        .expect("submit");
    let lease = server.claim(&tenant("acme"), &job.id).expect("claim");
    assert_eq!(lease.epoch, 1);
    assert!(matches!(
        server.complete(&tenant("acme"), &job.id, 0, "done"),
        Err(ServerError::StaleLease { .. })
    ));
    let done = server
        .complete(&tenant("acme"), &job.id, lease.epoch, "done")
        .expect("complete");
    assert!(done.state.is_terminal());
    assert!(server.claim(&tenant("acme"), &job.id).is_err());
}

#[test]
fn tenant_isolation_hides_other_tenants_jobs() {
    let mut server = server_with_tenant();
    server
        .register_tenant(
            tenant("other"),
            Quota {
                max_active_jobs: 2,
                max_total_jobs: 10,
            },
            "other-token-additive-0123456789",
        )
        .expect("register other");
    let (job, _) = server
        .submit(&tenant("acme"), "key-1", "work")
        .expect("submit");
    assert!(server.get(&tenant("other"), &job.id).is_err());
    assert!(server.claim(&tenant("other"), &job.id).is_err());
    assert_eq!(server.job_count(&tenant("acme")).expect("count"), 1);
    assert_eq!(server.job_count(&tenant("other")).expect("count"), 0);
}

#[test]
fn quota_enforces_active_job_limit() {
    let mut server = Server::new(ServerConfig::default());
    server
        .register_tenant(
            tenant("acme"),
            Quota {
                max_active_jobs: 1,
                max_total_jobs: 10,
            },
            TOKEN,
        )
        .expect("register");
    server.submit(&tenant("acme"), "k1", "one").expect("first");
    assert!(matches!(
        server.submit(&tenant("acme"), "k2", "two"),
        Err(ServerError::QuotaExceeded { .. })
    ));
}

#[test]
fn authenticate_requires_bearer_token() {
    let server = server_with_tenant();
    assert_eq!(
        server
            .authenticate(Some(&format!("Bearer {TOKEN}")))
            .expect("auth")
            .as_str(),
        "acme"
    );
    assert!(server.authenticate(None).is_err());
    assert!(server.authenticate(Some("Bearer wrong")).is_err());
    assert!(server.authenticate(Some(TOKEN)).is_err());
}
