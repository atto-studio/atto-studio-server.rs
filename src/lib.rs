//! Headless hosted harness service for [Atto Studio](https://github.com/atto-studio).
//!
//! Owns authenticated sessions, tenant isolation, per-tenant quotas, durable
//! jobs with idempotency keys and epoch fencing, and a small bounded HTTP/1.1
//! server built on `std::net`.
//!
//! * Every API operation requires a bearer token; tokens are stored only as
//!   SHA-256 digests and compared in constant time.
//! * Jobs are addressed by `(tenant, job id)`; another tenant's job is reported
//!   as `not_found`, never `forbidden`, so existence does not leak.
//! * State mutations are persisted to an append-only JSONL journal *before*
//!   they become visible in memory, so a crash cannot expose uncommitted work.
//! * Leases carry a monotonic epoch. Claiming, cancelling or recovering a job
//!   advances the epoch, fencing stale workers.
//! * HTTP parsing is bounded in header size, header count, body size and read
//!   timeout. It implements only the routes needed by the job API.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Maximum accepted HTTP body size.
pub const MAX_BODY_BYTES: usize = 65_536;
/// Maximum accepted HTTP header block size.
pub const MAX_HEADER_BYTES: usize = 16_384;
/// Maximum accepted HTTP header count.
pub const MAX_HEADERS: usize = 64;
/// Maximum job payload size.
pub const MAX_PAYLOAD_BYTES: usize = 16_384;
/// Maximum idempotency key length.
pub const MAX_IDEMPOTENCY_KEY: usize = 128;
/// Maximum journal file size loaded at startup.
pub const MAX_JOURNAL_BYTES: u64 = 16 * 1024 * 1024;
/// Maximum result or error string stored with a job.
pub const MAX_RESULT_BYTES: usize = 16_384;

/// Structured server errors with stable codes and HTTP status mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerError {
    /// Missing, malformed or unknown bearer token.
    Unauthorized,
    /// A field failed validation.
    InvalidInput {
        /// Field label.
        field: &'static str,
    },
    /// The tenant or job does not exist for this caller.
    NotFound,
    /// The request conflicts with current state.
    Conflict,
    /// An idempotency key was reused with a different payload.
    IdempotencyConflict,
    /// A per-tenant quota was reached.
    QuotaExceeded {
        /// The configured limit.
        limit: usize,
    },
    /// A job is not in the queued state required for claiming.
    JobNotQueued,
    /// The transition is not valid for the job's current state.
    InvalidTransition,
    /// A worker presented a stale epoch and was fenced.
    StaleLease {
        /// Current epoch.
        expected: u64,
        /// Presented epoch.
        provided: u64,
    },
    /// The journal contains a malformed complete record.
    JournalCorrupt,
    /// Journal I/O failed.
    JournalIo,
    /// HTTP framing was malformed or over limits.
    HttpMalformed {
        /// Stable reason label.
        reason: &'static str,
    },
    /// HTTP request body exceeded [`MAX_BODY_BYTES`].
    BodyTooLarge,
    /// An internal lock was poisoned.
    Internal,
}

impl ServerError {
    /// Stable snake_case code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Unauthorized => "unauthorized",
            Self::InvalidInput { .. } => "invalid_input",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::IdempotencyConflict => "idempotency_conflict",
            Self::QuotaExceeded { .. } => "quota_exceeded",
            Self::JobNotQueued => "job_not_queued",
            Self::InvalidTransition => "invalid_transition",
            Self::StaleLease { .. } => "stale_lease",
            Self::JournalCorrupt => "journal_corrupt",
            Self::JournalIo => "journal_io",
            Self::HttpMalformed { .. } => "http_malformed",
            Self::BodyTooLarge => "body_too_large",
            Self::Internal => "internal",
        }
    }

    /// HTTP status code for this error.
    #[must_use]
    pub const fn http_status(&self) -> u16 {
        match self {
            Self::Unauthorized => 401,
            Self::InvalidInput { .. } | Self::HttpMalformed { .. } => 400,
            Self::NotFound => 404,
            Self::Conflict
            | Self::IdempotencyConflict
            | Self::JobNotQueued
            | Self::InvalidTransition
            | Self::StaleLease { .. } => 409,
            Self::BodyTooLarge => 413,
            Self::QuotaExceeded { .. } => 429,
            Self::JournalCorrupt | Self::JournalIo | Self::Internal => 500,
        }
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput { field } => write!(f, "invalid input: {field}"),
            Self::QuotaExceeded { limit } => write!(f, "quota exceeded (limit {limit})"),
            Self::StaleLease { expected, provided } => {
                write!(
                    f,
                    "stale lease epoch {provided}, current epoch is {expected}"
                )
            }
            Self::HttpMalformed { reason } => write!(f, "malformed http request: {reason}"),
            other => f.write_str(match other {
                Self::Unauthorized => "unauthorized",
                Self::NotFound => "not found",
                Self::Conflict => "conflict",
                Self::IdempotencyConflict => "idempotency key reused with different payload",
                Self::JobNotQueued => "job is not queued",
                Self::InvalidTransition => "invalid job state transition",
                Self::JournalCorrupt => "journal is corrupt",
                Self::JournalIo => "journal I/O error",
                Self::BodyTooLarge => "request body too large",
                Self::Internal => "internal error",
                Self::InvalidInput { .. }
                | Self::QuotaExceeded { .. }
                | Self::StaleLease { .. }
                | Self::HttpMalformed { .. } => "error",
            }),
        }
    }
}

impl std::error::Error for ServerError {}

/// Validated tenant identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TenantId(String);

impl TenantId {
    /// Validate a tenant identifier.
    pub fn new(value: impl Into<String>) -> Result<Self, ServerError> {
        let value = value.into();
        if !valid_id(&value, 64) {
            return Err(ServerError::InvalidInput { field: "tenant_id" });
        }
        Ok(Self(value))
    }

    /// Borrow as a string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for TenantId {
    type Error = ServerError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<TenantId> for String {
    fn from(value: TenantId) -> Self {
        value.0
    }
}

/// Validated job identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct JobId(String);

impl JobId {
    /// Validate a job identifier.
    pub fn new(value: impl Into<String>) -> Result<Self, ServerError> {
        let value = value.into();
        if !valid_id(&value, 64) {
            return Err(ServerError::InvalidInput { field: "job_id" });
        }
        Ok(Self(value))
    }

    /// Borrow as a string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for JobId {
    type Error = ServerError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<JobId> for String {
    fn from(value: JobId) -> Self {
        value.0
    }
}

fn valid_id(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// Per-tenant quotas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quota {
    /// Maximum jobs in `queued` or `running` state.
    pub max_active_jobs: usize,
    /// Maximum retained jobs (all states).
    pub max_total_jobs: usize,
}

impl Quota {
    /// Validate quota bounds.
    pub fn validate(&self) -> Result<(), ServerError> {
        if self.max_active_jobs == 0
            || self.max_active_jobs > 1_000
            || self.max_total_jobs == 0
            || self.max_total_jobs > 100_000
            || self.max_active_jobs > self.max_total_jobs
        {
            return Err(ServerError::InvalidInput { field: "quota" });
        }
        Ok(())
    }
}

/// Job lifecycle state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum JobState {
    /// Waiting for a worker.
    Queued,
    /// Leased by a worker at a specific epoch.
    Running {
        /// Lease epoch.
        epoch: u64,
    },
    /// Completed successfully.
    Succeeded {
        /// Bounded result text.
        result: String,
    },
    /// Failed terminally.
    Failed {
        /// Bounded error text.
        error: String,
    },
    /// Cancelled by the tenant.
    Cancelled,
}

impl JobState {
    /// Whether the job is queued or running.
    #[must_use]
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Queued | Self::Running { .. })
    }

    /// Whether the job reached a terminal state.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        !self.is_active()
    }
}

/// A durable job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    /// Job identifier.
    pub id: JobId,
    /// Owning tenant.
    pub tenant: TenantId,
    /// Caller-supplied idempotency key.
    pub idempotency_key: String,
    /// Task payload.
    pub payload: String,
    /// Current fencing epoch.
    pub epoch: u64,
    /// Lifecycle state.
    pub state: JobState,
}

/// A granted worker lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lease {
    /// Job identifier.
    pub job_id: JobId,
    /// Epoch the worker must present on completion.
    pub epoch: u64,
}

/// Server configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    /// Maximum HTTP body size.
    pub max_body_bytes: usize,
    /// Maximum HTTP header block size.
    pub max_header_bytes: usize,
    /// HTTP read timeout in milliseconds.
    pub read_timeout_ms: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_body_bytes: MAX_BODY_BYTES,
            max_header_bytes: MAX_HEADER_BYTES,
            read_timeout_ms: 5_000,
        }
    }
}

/// HTTP response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    /// Status code.
    pub status: u16,
    /// JSON body bytes.
    pub body: Vec<u8>,
}

impl HttpResponse {
    /// Parse the body as JSON for tests and callers.
    #[must_use]
    pub fn json(&self) -> Option<serde_json::Value> {
        serde_json::from_slice(&self.body).ok()
    }
}

/// One journal record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case", deny_unknown_fields)]
enum JournalRecord {
    Submitted {
        job: Job,
    },
    Claimed {
        tenant: TenantId,
        job_id: JobId,
        epoch: u64,
    },
    Completed {
        tenant: TenantId,
        job_id: JobId,
        epoch: u64,
        result: String,
    },
    Failed {
        tenant: TenantId,
        job_id: JobId,
        epoch: u64,
        error: String,
    },
    Cancelled {
        tenant: TenantId,
        job_id: JobId,
        epoch: u64,
    },
    Requeued {
        tenant: TenantId,
        job_id: JobId,
        epoch: u64,
    },
}

fn append_record(path: &Path, record: &JournalRecord) -> Result<(), ServerError> {
    let line = serde_json::to_vec(record).map_err(|_| ServerError::JournalIo)?;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|_| ServerError::JournalIo)?;
    file.write_all(&line).map_err(|_| ServerError::JournalIo)?;
    file.write_all(b"\n").map_err(|_| ServerError::JournalIo)?;
    file.sync_data().map_err(|_| ServerError::JournalIo)
}

struct Credential {
    tenant: TenantId,
    token_hash: [u8; 32],
}

#[derive(Clone)]
struct State {
    quotas: BTreeMap<TenantId, Quota>,
    jobs: BTreeMap<JobId, Job>,
    by_key: BTreeMap<(TenantId, String), JobId>,
    next_job: u64,
}

impl Default for State {
    fn default() -> Self {
        Self {
            quotas: BTreeMap::new(),
            jobs: BTreeMap::new(),
            by_key: BTreeMap::new(),
            next_job: 1,
        }
    }
}

/// Hosted job service with authentication, quotas, durability and HTTP routes.
pub struct Server {
    config: ServerConfig,
    credentials: Vec<Credential>,
    state: Mutex<State>,
    journal: Option<PathBuf>,
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server")
            .field("config", &self.config)
            .field("journal", &self.journal)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Create an in-memory server.
    #[must_use]
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config,
            credentials: Vec::new(),
            state: Mutex::new(State::default()),
            journal: None,
        }
    }

    /// Create a server backed by an append-only journal, recovering any
    /// previously committed jobs. Jobs that were `running` at crash time are
    /// requeued with an advanced epoch so old workers are fenced.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::JournalCorrupt`] for a malformed complete
    /// record and [`ServerError::JournalIo`] for I/O failures.
    pub fn with_journal(
        config: ServerConfig,
        path: impl Into<PathBuf>,
    ) -> Result<Self, ServerError> {
        let path = path.into();
        let mut state = State::default();
        if path.exists() {
            let metadata = std::fs::metadata(&path).map_err(|_| ServerError::JournalIo)?;
            if metadata.len() > MAX_JOURNAL_BYTES {
                return Err(ServerError::JournalCorrupt);
            }
            let bytes = std::fs::read(&path).map_err(|_| ServerError::JournalIo)?;
            let text = String::from_utf8(bytes).map_err(|_| ServerError::JournalCorrupt)?;
            let lines: Vec<&str> = text.lines().collect();
            for (index, line) in lines.iter().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<JournalRecord>(line) {
                    Ok(record) => replay(&mut state, record)?,
                    Err(_) if index + 1 == lines.len() => break,
                    Err(_) => return Err(ServerError::JournalCorrupt),
                }
            }
        }
        let interrupted: Vec<(TenantId, JobId, u64)> = state
            .jobs
            .values()
            .filter(|job| matches!(job.state, JobState::Running { .. }))
            .map(|job| {
                let epoch = job.epoch.saturating_add(1);
                (job.tenant.clone(), job.id.clone(), epoch)
            })
            .collect();
        for (tenant, job_id, epoch) in interrupted {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                job.epoch = epoch;
                job.state = JobState::Queued;
            }
            append_record(
                &path,
                &JournalRecord::Requeued {
                    tenant,
                    job_id,
                    epoch,
                },
            )?;
        }
        Ok(Self {
            config,
            credentials: Vec::new(),
            state: Mutex::new(state),
            journal: Some(path),
        })
    }

    /// Register a tenant with quotas and a bearer token.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::InvalidInput`] for invalid ids, quota or token,
    /// and [`ServerError::Conflict`] when the tenant or token already exists.
    pub fn register_tenant(
        &mut self,
        tenant: TenantId,
        quota: Quota,
        token: &str,
    ) -> Result<(), ServerError> {
        quota.validate()?;
        if token.len() < 16
            || token.len() > 256
            || token.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(ServerError::InvalidInput { field: "token" });
        }
        let token_hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if self
            .credentials
            .iter()
            .any(|credential| credential.tenant == tenant)
        {
            return Err(ServerError::Conflict);
        }
        if self
            .credentials
            .iter()
            .any(|credential| ct_eq(&credential.token_hash, &token_hash))
        {
            return Err(ServerError::Conflict);
        }
        {
            let mut state = self.state.lock().map_err(|_| ServerError::Internal)?;
            if state.quotas.contains_key(&tenant) {
                return Err(ServerError::Conflict);
            }
            state.quotas.insert(tenant.clone(), quota);
        }
        self.credentials.push(Credential { tenant, token_hash });
        Ok(())
    }

    /// Authenticate an `Authorization` header value and return the tenant.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Unauthorized`] for a missing, malformed or unknown
    /// token.
    pub fn authenticate(&self, authorization: Option<&str>) -> Result<TenantId, ServerError> {
        let header = authorization.ok_or(ServerError::Unauthorized)?;
        let token = header
            .strip_prefix("Bearer ")
            .map(str::trim)
            .filter(|token| !token.is_empty() && !token.chars().any(char::is_whitespace))
            .ok_or(ServerError::Unauthorized)?;
        let presented: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut matched: Option<&TenantId> = None;
        for credential in &self.credentials {
            if ct_eq(&credential.token_hash, &presented) {
                matched = Some(&credential.tenant);
            }
        }
        matched.cloned().ok_or(ServerError::Unauthorized)
    }

    /// Submit a job with an idempotency key. Returns the job and whether it was
    /// newly created (`true`) or an idempotent replay (`false`).
    ///
    /// # Errors
    ///
    /// Returns validation, idempotency-conflict, quota and persistence errors.
    pub fn submit(
        &self,
        tenant: &TenantId,
        idempotency_key: &str,
        payload: &str,
    ) -> Result<(Job, bool), ServerError> {
        if idempotency_key.is_empty()
            || idempotency_key.len() > MAX_IDEMPOTENCY_KEY
            || !idempotency_key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
        {
            return Err(ServerError::InvalidInput {
                field: "idempotency_key",
            });
        }
        if payload.is_empty() || payload.len() > MAX_PAYLOAD_BYTES {
            return Err(ServerError::InvalidInput { field: "payload" });
        }
        let mut guard = self.state.lock().map_err(|_| ServerError::Internal)?;
        let mut next = guard.clone();
        let quota = *next.quotas.get(tenant).ok_or(ServerError::NotFound)?;
        let key = (tenant.clone(), idempotency_key.to_owned());
        if let Some(existing_id) = next.by_key.get(&key).cloned() {
            let existing = next.jobs.get(&existing_id).ok_or(ServerError::Internal)?;
            if existing.payload != payload {
                return Err(ServerError::IdempotencyConflict);
            }
            return Ok((existing.clone(), false));
        }
        let active = next
            .jobs
            .values()
            .filter(|job| &job.tenant == tenant && job.state.is_active())
            .count();
        if active >= quota.max_active_jobs {
            return Err(ServerError::QuotaExceeded {
                limit: quota.max_active_jobs,
            });
        }
        let total = next
            .jobs
            .values()
            .filter(|job| &job.tenant == tenant)
            .count();
        if total >= quota.max_total_jobs {
            return Err(ServerError::QuotaExceeded {
                limit: quota.max_total_jobs,
            });
        }
        let id = JobId(format!("job-{}", next.next_job));
        next.next_job = next.next_job.saturating_add(1);
        let job = Job {
            id: id.clone(),
            tenant: tenant.clone(),
            idempotency_key: idempotency_key.to_owned(),
            payload: payload.to_owned(),
            epoch: 0,
            state: JobState::Queued,
        };
        next.jobs.insert(id.clone(), job.clone());
        next.by_key.insert(key, id);
        self.persist(&JournalRecord::Submitted { job: job.clone() })?;
        *guard = next;
        Ok((job, true))
    }

    /// Fetch a job owned by `tenant`.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::NotFound`] when the job is absent or belongs to
    /// another tenant.
    pub fn get(&self, tenant: &TenantId, job_id: &JobId) -> Result<Job, ServerError> {
        let state = self.state.lock().map_err(|_| ServerError::Internal)?;
        let job = state.jobs.get(job_id).ok_or(ServerError::NotFound)?;
        if &job.tenant != tenant {
            return Err(ServerError::NotFound);
        }
        Ok(job.clone())
    }

    /// Claim the next lease for a queued job, advancing its epoch.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::NotFound`] for unknown/cross-tenant jobs,
    /// [`ServerError::JobNotQueued`] when the job already runs or is terminal.
    pub fn claim(&self, tenant: &TenantId, job_id: &JobId) -> Result<Lease, ServerError> {
        let mut guard = self.state.lock().map_err(|_| ServerError::Internal)?;
        let mut next = guard.clone();
        let job = next.jobs.get_mut(job_id).ok_or(ServerError::NotFound)?;
        if &job.tenant != tenant {
            return Err(ServerError::NotFound);
        }
        if job.state != JobState::Queued {
            return Err(match job.state {
                JobState::Running { .. } => ServerError::JobNotQueued,
                _ => ServerError::InvalidTransition,
            });
        }
        let epoch = job.epoch.saturating_add(1);
        job.epoch = epoch;
        job.state = JobState::Running { epoch };
        let record = JournalRecord::Claimed {
            tenant: tenant.clone(),
            job_id: job_id.clone(),
            epoch,
        };
        self.persist(&record)?;
        *guard = next;
        Ok(Lease {
            job_id: job_id.clone(),
            epoch,
        })
    }

    /// Complete a running job if the presented epoch is current.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::StaleLease`] for a fenced epoch and
    /// [`ServerError::InvalidTransition`] for non-running jobs.
    pub fn complete(
        &self,
        tenant: &TenantId,
        job_id: &JobId,
        epoch: u64,
        result: &str,
    ) -> Result<Job, ServerError> {
        if result.len() > MAX_RESULT_BYTES {
            return Err(ServerError::InvalidInput { field: "result" });
        }
        self.finish(tenant, job_id, epoch, Ok(result))
    }

    /// Fail a running job if the presented epoch is current.
    ///
    /// # Errors
    ///
    /// As [`Server::complete`].
    pub fn fail(
        &self,
        tenant: &TenantId,
        job_id: &JobId,
        epoch: u64,
        error: &str,
    ) -> Result<Job, ServerError> {
        if error.len() > MAX_RESULT_BYTES {
            return Err(ServerError::InvalidInput { field: "error" });
        }
        self.finish(tenant, job_id, epoch, Err(error))
    }

    fn finish(
        &self,
        tenant: &TenantId,
        job_id: &JobId,
        epoch: u64,
        outcome: Result<&str, &str>,
    ) -> Result<Job, ServerError> {
        let mut guard = self.state.lock().map_err(|_| ServerError::Internal)?;
        let mut next = guard.clone();
        let job = next.jobs.get_mut(job_id).ok_or(ServerError::NotFound)?;
        if &job.tenant != tenant {
            return Err(ServerError::NotFound);
        }
        match &job.state {
            JobState::Running { epoch: current } => {
                if *current != epoch {
                    return Err(ServerError::StaleLease {
                        expected: *current,
                        provided: epoch,
                    });
                }
            }
            _ => {
                if job.epoch != epoch {
                    return Err(ServerError::StaleLease {
                        expected: job.epoch,
                        provided: epoch,
                    });
                }
                return Err(ServerError::InvalidTransition);
            }
        }
        let (state, record) = match outcome {
            Ok(result) => {
                let result = result.to_owned();
                (
                    JobState::Succeeded {
                        result: result.clone(),
                    },
                    JournalRecord::Completed {
                        tenant: tenant.clone(),
                        job_id: job_id.clone(),
                        epoch,
                        result,
                    },
                )
            }
            Err(error) => {
                let error = error.to_owned();
                (
                    JobState::Failed {
                        error: error.clone(),
                    },
                    JournalRecord::Failed {
                        tenant: tenant.clone(),
                        job_id: job_id.clone(),
                        epoch,
                        error,
                    },
                )
            }
        };
        job.state = state;
        let snapshot = job.clone();
        self.persist(&record)?;
        *guard = next;
        Ok(snapshot)
    }

    /// Cancel a queued or running job, advancing its epoch so any live worker
    /// is fenced.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::InvalidTransition`] when the job already reached
    /// a terminal state.
    pub fn cancel(&self, tenant: &TenantId, job_id: &JobId) -> Result<Job, ServerError> {
        let mut guard = self.state.lock().map_err(|_| ServerError::Internal)?;
        let mut next = guard.clone();
        let job = next.jobs.get_mut(job_id).ok_or(ServerError::NotFound)?;
        if &job.tenant != tenant {
            return Err(ServerError::NotFound);
        }
        if job.state.is_terminal() {
            return Err(ServerError::InvalidTransition);
        }
        job.epoch = job.epoch.saturating_add(1);
        job.state = JobState::Cancelled;
        let record = JournalRecord::Cancelled {
            tenant: tenant.clone(),
            job_id: job_id.clone(),
            epoch: job.epoch,
        };
        self.persist(&record)?;
        let job = job.clone();
        *guard = next;
        Ok(job)
    }

    /// Total jobs stored for one tenant (diagnostics).
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Internal`] if the lock is poisoned.
    pub fn job_count(&self, tenant: &TenantId) -> Result<usize, ServerError> {
        let state = self.state.lock().map_err(|_| ServerError::Internal)?;
        Ok(state
            .jobs
            .values()
            .filter(|job| &job.tenant == tenant)
            .count())
    }

    fn persist(&self, record: &JournalRecord) -> Result<(), ServerError> {
        match &self.journal {
            Some(path) => append_record(path, record),
            None => Ok(()),
        }
    }

    /// Route one HTTP request. Pure and directly testable.
    #[must_use]
    pub fn handle_http(
        &self,
        method: &str,
        path: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> HttpResponse {
        if body.len() > self.config.max_body_bytes {
            return error_response(&ServerError::BodyTooLarge);
        }
        match (method, path) {
            ("GET", "/health") => json_response(200, &serde_json::json!({"status": "ok"})),
            ("POST", "/v1/jobs") => {
                let tenant = match self.authenticate_header(headers) {
                    Ok(tenant) => tenant,
                    Err(error) => return error_response(&error),
                };
                let Some(key) = header_value(headers, "idempotency-key") else {
                    return error_response(&ServerError::InvalidInput {
                        field: "idempotency_key",
                    });
                };
                let payload = match parse_body::<SubmitBody>(body) {
                    Ok(value) => value,
                    Err(error) => return error_response(&error),
                };
                match self.submit(&tenant, key, &payload.payload) {
                    Ok((job, created)) => json_response(
                        if created { 201 } else { 200 },
                        &serde_json::json!({"job": job, "created": created}),
                    ),
                    Err(error) => error_response(&error),
                }
            }
            _ => {
                let Some(rest) = path.strip_prefix("/v1/jobs/") else {
                    return error_response(&ServerError::NotFound);
                };
                let (id_part, action) = match rest.split_once('/') {
                    Some((id, action)) => (id, Some(action)),
                    None => (rest, None),
                };
                let Ok(job_id) = JobId::new(id_part) else {
                    return error_response(&ServerError::NotFound);
                };
                let tenant = match self.authenticate_header(headers) {
                    Ok(tenant) => tenant,
                    Err(error) => return error_response(&error),
                };
                match (method, action) {
                    ("GET", None) => match self.get(&tenant, &job_id) {
                        Ok(job) => json_response(200, &serde_json::json!({"job": job})),
                        Err(error) => error_response(&error),
                    },
                    ("POST", Some("claim")) => match self.claim(&tenant, &job_id) {
                        Ok(lease) => json_response(200, &serde_json::json!({"lease": lease})),
                        Err(error) => error_response(&error),
                    },
                    ("POST", Some("complete")) => {
                        let body: CompleteBody = match parse_body(body) {
                            Ok(body) => body,
                            Err(error) => return error_response(&error),
                        };
                        match self.complete(&tenant, &job_id, body.epoch, &body.result) {
                            Ok(job) => json_response(200, &serde_json::json!({"job": job})),
                            Err(error) => error_response(&error),
                        }
                    }
                    ("POST", Some("cancel")) => match self.cancel(&tenant, &job_id) {
                        Ok(job) => json_response(200, &serde_json::json!({"job": job})),
                        Err(error) => error_response(&error),
                    },
                    _ => error_response(&ServerError::NotFound),
                }
            }
        }
    }

    fn authenticate_header(&self, headers: &[(String, String)]) -> Result<TenantId, ServerError> {
        self.authenticate(header_value(headers, "authorization"))
    }

    /// Serve connections on `listener` until `stop` becomes true.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Internal`] when the listener cannot be put into
    /// non-blocking mode or fails unexpectedly.
    pub fn serve(&self, listener: &TcpListener, stop: Arc<AtomicBool>) -> Result<(), ServerError> {
        listener
            .set_nonblocking(true)
            .map_err(|_| ServerError::Internal)?;
        while !stop.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, _)) => {
                    self.handle_connection(stream);
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => return Err(ServerError::Internal),
            }
        }
        Ok(())
    }

    fn handle_connection(&self, mut stream: TcpStream) {
        let _ = stream.set_read_timeout(Some(Duration::from_millis(self.config.read_timeout_ms)));
        let _ = stream.set_write_timeout(Some(Duration::from_millis(self.config.read_timeout_ms)));
        let response = match self.read_and_handle(&stream) {
            Ok(response) => response,
            Err(error) => error_response(&error),
        };
        let _ = write_response(&mut stream, &response);
    }

    fn read_and_handle(&self, stream: &TcpStream) -> Result<HttpResponse, ServerError> {
        use std::io::Read as _;
        let mut reader =
            stream.take((self.config.max_header_bytes + self.config.max_body_bytes + 4) as u64);
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 4096];
        let head_end = loop {
            if let Some(position) = find_header_end(&buffer) {
                break position;
            }
            if buffer.len() > self.config.max_header_bytes {
                return Err(ServerError::HttpMalformed {
                    reason: "header block too large",
                });
            }
            let read = reader
                .read(&mut chunk)
                .map_err(|_| ServerError::HttpMalformed {
                    reason: "read failed",
                })?;
            if read == 0 {
                return Err(ServerError::HttpMalformed {
                    reason: "connection closed before headers",
                });
            }
            buffer.extend_from_slice(&chunk[..read]);
            if buffer.len() > self.config.max_header_bytes && find_header_end(&buffer).is_none() {
                return Err(ServerError::HttpMalformed {
                    reason: "header block too large",
                });
            }
        };
        if head_end > self.config.max_header_bytes {
            return Err(ServerError::HttpMalformed {
                reason: "header block too large",
            });
        }
        let head = String::from_utf8(buffer[..head_end].to_vec()).map_err(|_| {
            ServerError::HttpMalformed {
                reason: "headers are not utf-8",
            }
        })?;
        let mut lines = head.split("\r\n");
        let request_line = lines.next().ok_or(ServerError::HttpMalformed {
            reason: "missing request line",
        })?;
        let mut parts = request_line.split(' ');
        let method = parts.next().unwrap_or("");
        let target = parts.next().unwrap_or("");
        let version = parts.next().unwrap_or("");
        if method.is_empty()
            || target.is_empty()
            || parts.next().is_some()
            || !version.starts_with("HTTP/1.")
        {
            return Err(ServerError::HttpMalformed {
                reason: "invalid request line",
            });
        }
        let mut headers = Vec::new();
        for line in lines {
            if line.is_empty() {
                continue;
            }
            if headers.len() >= MAX_HEADERS {
                return Err(ServerError::HttpMalformed {
                    reason: "too many headers",
                });
            }
            let (name, value) = line.split_once(':').ok_or(ServerError::HttpMalformed {
                reason: "malformed header",
            })?;
            headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
        }
        if headers.iter().any(|(name, _)| name == "transfer-encoding") {
            return Err(ServerError::HttpMalformed {
                reason: "transfer-encoding is not supported",
            });
        }
        let content_length = match header_value(&headers, "content-length") {
            Some(value) => value
                .parse::<usize>()
                .map_err(|_| ServerError::HttpMalformed {
                    reason: "invalid content-length",
                })?,
            None => 0,
        };
        if content_length > self.config.max_body_bytes {
            return Err(ServerError::BodyTooLarge);
        }
        let body_start = head_end + 4;
        let mut body = if buffer.len() > body_start {
            buffer[body_start..].to_vec()
        } else {
            Vec::new()
        };
        if body.len() > content_length {
            body.truncate(content_length);
        }
        while body.len() < content_length {
            let read = reader
                .read(&mut chunk)
                .map_err(|_| ServerError::HttpMalformed {
                    reason: "body read failed",
                })?;
            if read == 0 {
                return Err(ServerError::HttpMalformed {
                    reason: "truncated body",
                });
            }
            let take = read.min(content_length - body.len());
            body.extend_from_slice(&chunk[..take]);
        }
        let path = target.split('?').next().unwrap_or(target);
        Ok(self.handle_http(method, path, &headers, &body))
    }
}

fn replay(state: &mut State, record: JournalRecord) -> Result<(), ServerError> {
    match record {
        JournalRecord::Submitted { job } => {
            if let Some(number) = job
                .id
                .as_str()
                .strip_prefix("job-")
                .and_then(|value| value.parse::<u64>().ok())
            {
                state.next_job = state.next_job.max(number.saturating_add(1));
            }
            state.by_key.insert(
                (job.tenant.clone(), job.idempotency_key.clone()),
                job.id.clone(),
            );
            state.jobs.insert(job.id.clone(), job);
        }
        JournalRecord::Claimed {
            tenant,
            job_id,
            epoch,
        } => {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                if job.tenant == tenant {
                    job.epoch = epoch;
                    job.state = JobState::Running { epoch };
                }
            }
        }
        JournalRecord::Completed {
            tenant,
            job_id,
            epoch,
            result,
        } => {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                if job.tenant == tenant
                    && matches!(job.state, JobState::Running { epoch: current } if current == epoch)
                {
                    job.state = JobState::Succeeded { result };
                }
            }
        }
        JournalRecord::Failed {
            tenant,
            job_id,
            epoch,
            error,
        } => {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                if job.tenant == tenant
                    && matches!(job.state, JobState::Running { epoch: current } if current == epoch)
                {
                    job.state = JobState::Failed { error };
                }
            }
        }
        JournalRecord::Cancelled {
            tenant,
            job_id,
            epoch,
        } => {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                if job.tenant == tenant {
                    job.epoch = epoch;
                    job.state = JobState::Cancelled;
                }
            }
        }
        JournalRecord::Requeued {
            tenant,
            job_id,
            epoch,
        } => {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                if job.tenant == tenant && job.epoch <= epoch {
                    job.epoch = epoch;
                    job.state = JobState::Queued;
                }
            }
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitBody {
    payload: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompleteBody {
    epoch: u64,
    result: String,
}

fn parse_body<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, ServerError> {
    serde_json::from_slice(body).map_err(|_| ServerError::InvalidInput { field: "body" })
}

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

fn json_response(status: u16, value: &serde_json::Value) -> HttpResponse {
    HttpResponse {
        status,
        body: serde_json::to_vec(value).unwrap_or_default(),
    }
}

fn error_response(error: &ServerError) -> HttpResponse {
    let mut body = serde_json::json!({"error": error.code()});
    if let ServerError::StaleLease { expected, provided } = error {
        body = serde_json::json!({
            "error": error.code(),
            "expected": expected,
            "provided": provided,
        });
    }
    json_response(error.http_status(), &body)
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn write_response(stream: &mut TcpStream, response: &HttpResponse) -> std::io::Result<()> {
    let reason = match response.status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        409 => "Conflict",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        _ => "Internal Server Error",
    };
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        response.status,
        reason,
        response.body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(&response.body)?;
    stream.flush()
}

fn ct_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}
