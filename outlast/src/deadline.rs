#![doc = include_str!("../docs/deadline.md")]
#![warn(missing_docs)]

use crate::Migration;
use std::future::Future;
use std::pin::pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

pub use crate::worker::{Backoff, BoxError, Panicked, Panics};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::types::Json;
use sqlx::{PgConnection, PgExecutor, PgPool};
use uuid::Uuid;

/// The SQL that creates the tables of this module, oldest first. Apply each
/// once, in order, with the migration tool of the application, or take
/// [`crate::migrations`] for the SQL of every module the features turn on.
/// The tables are created in the first schema of the connection's
/// `search_path`.
pub const MIGRATIONS: &[Migration] = &[
    Migration::new(
        "deadline",
        "0001_create_outlast_deadline",
        include_str!("../migrations/deadline/0001_create_outlast_deadline.sql"),
    ),
    Migration::new(
        "deadline",
        "0002_outlast_deadline_first_due_at",
        include_str!("../migrations/deadline/0002_outlast_deadline_first_due_at.sql"),
    ),
];

/// The identifier of a scheduled deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DeadlineId(pub Uuid);

/// Schedules a deadline of `kind` that is due `after` from now, by the
/// database clock.
///
/// Pass the caller's transaction as `executor` so that the deadline commits
/// or rolls back with the rest of the caller's work.
pub async fn schedule<'c, P>(
    executor: impl PgExecutor<'c>,
    kind: &str,
    payload: &P,
    after: Duration,
) -> Result<DeadlineId, sqlx::Error>
where
    P: Serialize + ?Sized,
{
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO outlast_deadline (id, kind, payload, due_at, first_due_at) \
         VALUES ($1, $2, $3, now() + make_interval(secs => $4), now() + make_interval(secs => $4))",
    )
    .bind(id)
    .bind(kind)
    .bind(Json(payload))
    .bind(after.as_secs_f64())
    .execute(executor)
    .await?;
    Ok(DeadlineId(id))
}

/// Cancels a deadline, failed or not, and returns whether it still existed.
///
/// A deadline whose handler is running when the cancellation commits does
/// not complete: the handler's transaction is rolled back. A deadline that
/// completed first returns `false`.
pub async fn cancel<'c>(
    executor: impl PgExecutor<'c>,
    id: DeadlineId,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query("DELETE FROM outlast_deadline WHERE id = $1")
        .bind(id.0)
        .execute(executor)
        .await?;
    Ok(result.rows_affected() == 1)
}

/// Makes a failed deadline due now with all its attempts, and returns
/// whether it was failed. A deadline that did not fail, or is gone, is left
/// as it is and returns `false`, so of two calls for one failed deadline
/// only the first returns `true`.
///
/// The deadline keeps its last error and the time it was first due. Pass
/// the caller's transaction as `executor` to commit the new run with a
/// record of who asked for it.
pub async fn run_again<'c>(
    executor: impl PgExecutor<'c>,
    id: DeadlineId,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE outlast_deadline \
         SET failed_at = NULL, attempts = 0, due_at = now(), \
             lease_token = NULL, lease_until = NULL \
         WHERE id = $1 AND failed_at IS NOT NULL",
    )
    .bind(id.0)
    .execute(executor)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// A deadline that used all its attempts and does not run again by itself.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct FailedDeadline {
    /// The deadline.
    pub id: DeadlineId,
    /// The kind it was scheduled with.
    pub kind: String,
    /// The payload it was scheduled with.
    pub payload: Value,
    /// The number of attempts made.
    pub attempts: u32,
    /// The error of the last attempt.
    pub last_error: Option<String>,
}

/// The deadlines that did not run when they were due.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub struct Overdue {
    /// The number of deadlines that used all their attempts.
    pub failed: u64,
    /// The time since the oldest deadline that can still run was first due,
    /// by the clock of the database. `None` when none was due yet.
    pub oldest: Option<Duration>,
}

/// Counts the failed deadlines and measures how long ago the oldest deadline
/// that can still run was first due. A retry does not make a deadline
/// younger, so a deadline that keeps failing is overdue since the time it
/// was scheduled for.
pub async fn overdue<'c>(executor: impl PgExecutor<'c>) -> Result<Overdue, sqlx::Error> {
    let (failed, oldest): (i64, Option<f64>) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE failed_at IS NOT NULL), \
                extract(epoch FROM now() - min(LEAST(first_due_at, due_at)) \
                    FILTER (WHERE failed_at IS NULL \
                        AND LEAST(first_due_at, due_at) <= now()))::float8 \
         FROM outlast_deadline",
    )
    .fetch_one(executor)
    .await?;
    Ok(Overdue {
        failed: failed.unsigned_abs(),
        oldest: oldest.map(|seconds| Duration::from_secs_f64(seconds.max(0.0))),
    })
}

/// Lists the deadlines that used all their attempts, oldest due first, at
/// most `limit` of them.
pub async fn failed<'c>(
    executor: impl PgExecutor<'c>,
    limit: u32,
) -> Result<Vec<FailedDeadline>, sqlx::Error> {
    let rows: Vec<(Uuid, String, Value, i32, Option<String>)> = sqlx::query_as(
        "SELECT id, kind, payload, attempts, last_error FROM outlast_deadline \
         WHERE failed_at IS NOT NULL ORDER BY due_at, id LIMIT $1",
    )
    .bind(i64::from(limit))
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, kind, payload, attempts, last_error)| FailedDeadline {
            id: DeadlineId(id),
            kind,
            payload,
            attempts: attempts.unsigned_abs(),
            last_error,
        })
        .collect())
}

/// A deadline that was first due some time ago and is still in the table:
/// one that no worker took, one that waits for its next attempt, or one that
/// used all its attempts.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct LateDeadline {
    /// The deadline.
    pub id: DeadlineId,
    /// The kind it was scheduled with.
    pub kind: String,
    /// The payload it was scheduled with.
    pub payload: Value,
    /// The number of attempts made.
    pub attempts: u32,
    /// The error of the last attempt that failed.
    pub last_error: Option<String>,
    /// The time since it was first due, by the clock of the database.
    pub late: Duration,
    /// Whether it used all its attempts and will not run again.
    pub failed: bool,
}

type LateRow = (Uuid, String, Value, i32, Option<String>, f64, bool);

/// Lists the deadlines that were first due more than `longer_than` ago and
/// the failed ones of any age, the one that was due first at the head, at
/// most `limit` of them. A retry does not take a deadline off the list.
pub async fn late<'c>(
    executor: impl PgExecutor<'c>,
    longer_than: Duration,
    limit: u32,
) -> Result<Vec<LateDeadline>, sqlx::Error> {
    let rows: Vec<LateRow> = sqlx::query_as(
        "SELECT id, kind, payload, attempts, last_error, \
                extract(epoch FROM now() - LEAST(first_due_at, due_at))::float8, \
                failed_at IS NOT NULL \
         FROM outlast_deadline \
         WHERE failed_at IS NOT NULL \
            OR LEAST(first_due_at, due_at) <= now() - make_interval(secs => $1) \
         ORDER BY LEAST(first_due_at, due_at), id LIMIT $2",
    )
    .bind(longer_than.as_secs_f64())
    .bind(i64::from(limit))
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, kind, payload, attempts, last_error, late, failed)| LateDeadline {
                id: DeadlineId(id),
                kind,
                payload,
                attempts: attempts.unsigned_abs(),
                last_error,
                late: Duration::from_secs_f64(late.max(0.0)),
                failed,
            },
        )
        .collect())
}

/// A due deadline, as a handler receives it.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Deadline {
    /// The deadline.
    pub id: DeadlineId,
    /// The kind it was scheduled with.
    pub kind: String,
    /// The payload it was scheduled with.
    pub payload: Value,
    /// This attempt, counted from 1 across every worker and restart.
    pub attempt: u32,
}

impl Deadline {
    /// A deadline as a worker hands it over on its first attempt, with a new
    /// random id, for a test of your [`DeadlineHandler`].
    pub fn new(
        kind: impl Into<String>,
        payload: &(impl Serialize + ?Sized),
    ) -> Result<Deadline, serde_json::Error> {
        Ok(Deadline {
            id: DeadlineId(Uuid::new_v4()),
            kind: kind.into(),
            payload: serde_json::to_value(payload)?,
            attempt: 1,
        })
    }

    /// Deserializes the payload.
    pub fn payload<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        T::deserialize(&self.payload)
    }
}

/// Runs due deadlines of the kinds it names.
pub trait DeadlineHandler: Send + Sync {
    /// The kinds this handler runs. A worker never takes a deadline of
    /// another kind, so a deadline scheduled by a newer version of the
    /// application waits for a worker that knows it.
    fn kinds(&self) -> Vec<String>;

    /// Runs one deadline in `conn`, a transaction that removes the deadline
    /// when it commits. An error rolls the transaction back and schedules
    /// another attempt. A handler that returns after its lease ended, once
    /// another worker took the deadline over, is rolled back too.
    ///
    /// The default [`DeadlineHandler::handle_many`] calls it for several
    /// deadlines in one transaction. There they share `now()`, settings made
    /// with `SET LOCAL`, and every lock until the last of them is done.
    ///
    /// Do not [`cancel`] the running deadline from its own handler. The
    /// worker would find the deadline gone, take the run for a cancellation
    /// by someone else, and roll it back.
    fn handle(
        &self,
        conn: &mut PgConnection,
        deadline: &Deadline,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Runs several deadlines in `conn`, one transaction that removes them
    /// all when it commits. [`DeadlineWorker::run`] calls it only when
    /// [`WorkerConfig::batch`] is above 1, so that a handler can do the work
    /// of many deadlines in a few statements. The default calls
    /// [`DeadlineHandler::handle`] for each in turn.
    ///
    /// When it returns an error or panics, or one of the deadlines was taken
    /// over or cancelled, or stays locked by another transaction for about
    /// 60 ms after the batch ended, the worker rolls the whole transaction
    /// back. It never waits for such a lock. It then runs each
    /// deadline that it still holds alone with [`DeadlineHandler::handle`],
    /// one after another, so that each commits, retries, fails or leaves on
    /// its own, and answers [`Outcome::Fenced`] for the others.
    ///
    /// Nothing of a batch that fails commits, but what it did outside the
    /// database stays done: a deadline that then succeeds alone made its
    /// calls to other services twice, because another deadline of its batch
    /// failed. Make those calls idempotent. Take the locks of your own rows
    /// in one order, for example by id, so that two batches do not deadlock.
    /// Do not [`cancel`] a deadline of the batch, or the whole batch runs
    /// again.
    fn handle_many(
        &self,
        conn: &mut PgConnection,
        deadlines: &[Deadline],
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        async move {
            for deadline in deadlines {
                self.handle(conn, deadline).await?;
            }
            Ok(())
        }
    }
}

/// How a [`DeadlineWorker`] takes and retries deadlines.
///
/// Start from the default and set the fields that you change, because a
/// later release can add a field:
///
/// ```
/// use outlast::deadline::WorkerConfig;
///
/// let mut config = WorkerConfig::default();
/// config.concurrency = 8;
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerConfig {
    /// How long a worker owns a deadline it took. After that another worker
    /// may take it, and the first worker's result is rejected. With
    /// [`WorkerConfig::batch`] above 1 it covers the whole batch and, when
    /// the batch fails, each of its deadlines that then runs alone.
    pub lease: Duration,
    /// The longest [`DeadlineWorker::run`] waits when nothing is due. Each
    /// time it takes deadlines it also reads the due time of the next one
    /// within this interval, and wakes then, so a deadline it saw runs at its
    /// due time when a worker is free. Any other deadline waits for its next
    /// look, at most this long. The default, 100 ms, costs each idle worker
    /// about ten transactions a second that write nothing.
    pub poll_interval: Duration,
    /// The number of attempts before a deadline is marked failed.
    pub max_attempts: u32,
    /// The delay before each retry.
    pub backoff: Backoff,
    /// How many deadlines [`DeadlineWorker::run`] takes at once and runs at
    /// the same time, each in a transaction of its own. 0 counts as 1. The
    /// pool needs a connection for each.
    pub concurrency: usize,
    /// How many deadlines each of those runs hands to
    /// [`DeadlineHandler::handle_many`] in one transaction. 0 and 1 run each
    /// deadline alone with [`DeadlineHandler::handle`]. A larger batch takes
    /// fewer round trips for each deadline, and a failure in it runs its
    /// deadlines again alone, one after another, on the same one connection.
    /// It gains most when `handle_many` is overridden to do the work of the
    /// batch in a few statements; the default still runs the handlers one
    /// after another, within one lease.
    pub batch: u32,
    /// How long a worker keeps deadlines whose handlers are still running,
    /// `None`, the default, for a lease that is never extended.
    ///
    /// With `Some(time)` the worker writes `now() + lease` again every third
    /// of [`WorkerConfig::lease`] for the deadlines it is still working on,
    /// in one statement. A handler can then run longer than the lease, and
    /// the deadline of a worker that died still waits no longer than the
    /// lease. A `time` less than a third of the lease above it extends
    /// nothing.
    ///
    /// The worker stops extending so that the last lease ends about `time`
    /// after it took the deadlines, and a handler that hangs then loses its
    /// deadline to another worker. It counts extensions, by a timer of the
    /// process, so `time` is not exact. With [`WorkerConfig::batch`] above 1
    /// it covers the batch and the deadlines that run alone after it.
    ///
    /// The pool needs one connection more than
    /// [`WorkerConfig::concurrency`], for the time of a statement. Its
    /// connections must default to `READ COMMITTED`: at another level the
    /// worker extends nothing and logs a warning. A handler that blocks its
    /// thread stops the extension too. When no extension succeeds within a
    /// lease, another worker takes the deadline and this one goes on until
    /// its result is rejected, as without this field.
    pub extend_up_to: Option<Duration>,
}

impl WorkerConfig {
    fn extensions(&self) -> u128 {
        let every = (self.lease / 3).as_nanos();
        self.extend_up_to
            .map(|time| time.saturating_sub(self.lease).as_nanos())
            .and_then(|beyond| beyond.checked_div(every))
            .unwrap_or(0)
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        WorkerConfig {
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_millis(100),
            max_attempts: 5,
            backoff: Backoff {
                first: Duration::from_secs(1),
                max: Duration::from_secs(300),
            },
            concurrency: 1,
            batch: 1,
            extend_up_to: None,
        }
    }
}

/// What [`DeadlineWorker::run_once`] did with the deadline it took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// The handler succeeded and the deadline is gone.
    Completed(DeadlineId),
    /// The handler failed and the deadline is due again after `retry_in`.
    Retrying {
        /// The deadline.
        id: DeadlineId,
        /// The attempt that failed.
        attempt: u32,
        /// The delay before the next attempt.
        retry_in: Duration,
    },
    /// The deadline used its last attempt and is marked failed.
    Failed(DeadlineId),
    /// The lease ended and another worker took the deadline, or it was
    /// cancelled, before this worker finished. Its work was rolled back.
    Fenced(DeadlineId),
    /// The handler returned [`Leave`]. Its work was rolled back, the attempt
    /// was given back, and the deadline is due again after `Backoff::first`.
    Left(DeadlineId),
}

/// The error a handler returns to leave a deadline to another worker, for
/// example because the deadline points at data that a newer version of the
/// application wrote and this version cannot read.
///
/// The worker rolls the handler's transaction back, gives the attempt back,
/// and makes the deadline due again after [`Backoff::first`], so that a
/// rolling deployment does not use up the attempts of a deadline.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Leave;

impl std::fmt::Display for Leave {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the handler left the deadline to another worker")
    }
}

impl std::error::Error for Leave {}

/// A handle to one local [`DeadlineWorker`]. Clones wake the same worker.
#[derive(Clone, Debug)]
pub struct Wake(std::sync::Arc<tokio::sync::Notify>);

impl Wake {
    /// After commit, interrupt the wait for the next poll or known deadline.
    /// Repeated signals can coalesce. A running handler finishes normally.
    pub fn wake(&self) {
        self.0.notify_one();
    }
}

/// The PostgreSQL channel used by [`Notifier`] and [`wake_on_notify`].
pub const CHANNEL: &str = "outlast_deadline";

/// Wake a worker on each notification until `shutdown` completes.
/// Holds one connection from `pool` for LISTEN. A disconnect wakes the
/// worker and the listener reconnects. Polling covers missed notifications.
///
/// # Errors
///
/// Returns a connection or LISTEN error at startup. Later errors are retried.
pub async fn wake_on_notify(
    pool: &PgPool,
    wake: Wake,
    shutdown: impl Future<Output = ()>,
) -> Result<(), sqlx::Error> {
    crate::worker::notify::listen(pool, CHANNEL, &wake.0, shutdown).await
}

/// Asks workers running [`wake_on_notify`] to check for earlier deadlines.
/// Clones share a background task that ends when the last sender is dropped.
#[derive(Clone, Debug)]
pub struct Notifier {
    asked: tokio::sync::mpsc::Sender<()>,
}

impl Notifier {
    /// Minimum pause between notification attempts by this notifier.
    pub const SPACING: Duration = crate::worker::notify::SPACING;

    /// Send notifications on a connection from `pool`.
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime.
    pub fn new(pool: PgPool) -> Self {
        Self {
            asked: crate::worker::notify::sender(pool, CHANNEL),
        }
    }

    /// Call after commit. Returns immediately. Pending requests coalesce.
    /// A failed attempt is logged and polling continues.
    pub fn notify(&self) {
        let _ = self.asked.try_send(());
    }
}

/// Takes due deadlines and runs them through a handler.
///
/// Any number of workers, in any number of processes, can share one table.
pub struct DeadlineWorker<H> {
    pool: PgPool,
    handler: H,
    kinds: Vec<String>,
    config: WorkerConfig,
    panics: Panics,
    wake: Wake,
}

const BATCH_DELETE_PAUSES: [Duration; 6] = [
    Duration::from_millis(1),
    Duration::from_millis(2),
    Duration::from_millis(4),
    Duration::from_millis(8),
    Duration::from_millis(16),
    Duration::from_millis(32),
];

type ClaimRow = (
    Option<Uuid>,
    Option<String>,
    Option<Value>,
    Option<i32>,
    Option<f64>,
);

struct Claim {
    deadline: Deadline,
    lease_token: Uuid,
}

struct Held {
    lease_token: Uuid,
    working: Mutex<Vec<Uuid>>,
}

impl Held {
    fn of(claims: &[Claim]) -> Held {
        Held {
            lease_token: claims
                .first()
                .map_or(Uuid::nil(), |claim| claim.lease_token),
            working: Mutex::new(claims.iter().map(|claim| claim.deadline.id.0).collect()),
        }
    }

    fn working(&self) -> MutexGuard<'_, Vec<Uuid>> {
        self.working.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn ended(&self, id: DeadlineId) {
        self.working().retain(|working| *working != id.0);
    }
}

impl<H: DeadlineHandler> DeadlineWorker<H> {
    /// A worker that takes deadlines from `pool`.
    pub fn new(pool: PgPool, handler: H, config: WorkerConfig) -> Self {
        let kinds = handler.kinds();
        DeadlineWorker {
            pool,
            handler,
            kinds,
            config,
            panics: Panics::default(),
            wake: Wake(Default::default()),
        }
    }

    /// A handle that wakes [`Self::run`] after an earlier deadline commits.
    pub fn wake(&self) -> Wake {
        self.wake.clone()
    }

    /// The panics that [`DeadlineWorker::run`] outlived. Take it before the
    /// worker moves into its task, and serve its count as a metric.
    pub fn panics(&self) -> Panics {
        self.panics.clone()
    }

    /// Takes one due deadline, if there is one, and runs it. A panic of the
    /// handler unwinds into the caller, and the deadline waits for its lease
    /// to end.
    pub async fn run_once(&self) -> Result<Option<Outcome>, sqlx::Error> {
        self.step(false).await
    }

    async fn step(&self, outliving_panics: bool) -> Result<Option<Outcome>, sqlx::Error> {
        let Some(claim) = self.claim(1).await?.0.pop() else {
            return Ok(None);
        };
        let held = Held::of(std::slice::from_ref(&claim));
        self.extending(&held, self.finish(claim, outliving_panics))
            .await
            .map(Some)
    }

    async fn extending<T>(&self, held: &Held, work: impl Future<Output = T>) -> T {
        let extensions = self.config.extensions();
        if extensions == 0 {
            return work.await;
        }
        let mut work = pin!(work);
        tokio::select! {
            biased;
            () = self.extend(held, extensions) => {}
            done = &mut work => return done,
        }
        work.await
    }

    async fn extend(&self, held: &Held, extensions: u128) {
        let every = self.config.lease / 3;
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        for _ in 0..extensions {
            ticks.tick().await;
            let mut conn = match tokio::time::timeout(every, self.pool.acquire()).await {
                Ok(Ok(conn)) => conn,
                Ok(Err(error)) => {
                    tracing::warn!(%error, "the lease of the running deadlines was not extended");
                    continue;
                }
                Err(_) => {
                    tracing::warn!(
                        "the lease of the running deadlines was not extended: the pool needs one connection more than the concurrency of the worker"
                    );
                    continue;
                }
            };
            let working = held.working().clone();
            let extended = sqlx::query_scalar::<_, bool>(
                "WITH extended AS ( \
                     UPDATE outlast_deadline SET lease_until = now() + make_interval(secs => $3) \
                     WHERE current_setting('transaction_isolation') = 'read committed' \
                       AND id = ANY(ARRAY( \
                           SELECT id FROM outlast_deadline \
                           WHERE id = ANY($1) AND lease_token = $2 \
                           FOR UPDATE SKIP LOCKED))) \
                 SELECT current_setting('transaction_isolation') = 'read committed'",
            )
            .bind(working)
            .bind(held.lease_token)
            .bind(self.config.lease.as_secs_f64())
            .fetch_one(&mut *conn)
            .await;
            match extended {
                Ok(true) => {}
                Ok(false) => {
                    tracing::warn!(
                        "a lease is extended only at READ COMMITTED; the pool of this deadline worker defaults to another isolation level"
                    );
                    return;
                }
                Err(error) => {
                    tracing::warn!(%error, "the lease of the running deadlines was not extended");
                }
            }
        }
    }

    async fn steps(&self) -> Result<Duration, sqlx::Error> {
        let batch = usize::try_from(self.config.batch.max(1)).unwrap_or(usize::MAX);
        let (claims, next) = self
            .claim(self.config.concurrency.max(1).saturating_mul(batch))
            .await?;
        if claims.is_empty() {
            return Ok(next.unwrap_or(Duration::MAX));
        }
        let held = Held::of(&claims);
        let mut batches = Vec::new();
        let mut claims = claims.into_iter().peekable();
        while claims.peek().is_some() {
            batches.push(claims.by_ref().take(batch).collect::<Vec<_>>());
        }
        let finished = self
            .extending(
                &held,
                futures_util::future::join_all(
                    batches
                        .into_iter()
                        .map(|batch| self.finish_many(batch, &held)),
                ),
            )
            .await;
        for result in finished.into_iter().flatten() {
            if let Err(error) = result {
                tracing::warn!(%error, "outlast deadline step failed");
            }
        }
        Ok(Duration::ZERO)
    }

    async fn finish_many(
        &self,
        claims: Vec<Claim>,
        held: &Held,
    ) -> Vec<Result<Outcome, sqlx::Error>> {
        let (claims, spent): (Vec<_>, Vec<_>) = claims
            .into_iter()
            .partition(|claim| claim.deadline.attempt <= self.config.max_attempts);
        let mut outcomes = Vec::with_capacity(claims.len() + spent.len());
        for claim in spent {
            outcomes.push(self.finish_one(claim, held).await);
        }
        let alone = if claims.len() > 1 {
            match self.run_together(&claims).await {
                Ok(None) => {
                    outcomes.extend(
                        claims
                            .iter()
                            .map(|claim| Ok(Outcome::Completed(claim.deadline.id))),
                    );
                    return outcomes;
                }
                Ok(Some(still_held)) => {
                    let (kept, lost): (Vec<_>, Vec<_>) = claims
                        .into_iter()
                        .partition(|claim| still_held.contains(&claim.deadline.id.0));
                    outcomes.extend(
                        lost.iter()
                            .map(|claim| Ok(Outcome::Fenced(claim.deadline.id))),
                    );
                    kept
                }
                Err(error) => {
                    for claim in &claims {
                        held.ended(claim.deadline.id);
                    }
                    outcomes.push(Err(error));
                    return outcomes;
                }
            }
        } else {
            claims
        };
        for claim in alone {
            outcomes.push(self.finish_one(claim, held).await);
        }
        outcomes
    }

    async fn finish_one(&self, claim: Claim, held: &Held) -> Result<Outcome, sqlx::Error> {
        let id = claim.deadline.id;
        let outcome = self.finish(claim, true).await;
        held.ended(id);
        outcome
    }

    async fn run_together(&self, claims: &[Claim]) -> Result<Option<Vec<Uuid>>, sqlx::Error> {
        let deadlines: Vec<Deadline> = claims.iter().map(|c| c.deadline.clone()).collect();
        let ids: Vec<Uuid> = deadlines.iter().map(|d| d.id.0).collect();
        let lease_token = claims[0].lease_token;
        let mut tx = self.pool.begin().await?;
        match self
            .panics
            .caught(self.handler.handle_many(&mut tx, &deadlines))
            .await
        {
            Ok(Ok(())) => {
                let mut deleted = 0;
                let mut pauses = BATCH_DELETE_PAUSES.iter();
                loop {
                    let (gone, locked): (i64, i64) = sqlx::query_as(
                        "WITH gone AS ( \
                             DELETE FROM outlast_deadline WHERE id IN ( \
                                 SELECT id FROM outlast_deadline \
                                 WHERE id = ANY($1) AND lease_token = $2 \
                                 FOR UPDATE SKIP LOCKED) \
                             RETURNING 1) \
                         SELECT (SELECT count(*) FROM gone), \
                                (SELECT count(*) FROM outlast_deadline \
                                 WHERE id = ANY($1) AND lease_token = $2) - (SELECT count(*) FROM gone)",
                    )
                    .bind(&ids)
                    .bind(lease_token)
                    .fetch_one(&mut *tx)
                    .await?;
                    deleted += usize::try_from(gone).unwrap_or(0);
                    match pauses.next() {
                        Some(pause) if locked > 0 => tokio::time::sleep(*pause).await,
                        _ => break,
                    }
                }
                if deleted == ids.len() {
                    tx.commit().await?;
                    return Ok(None);
                }
                tracing::warn!(
                    deadlines = ids.len(),
                    "a deadline of a batch was taken over, cancelled or locked while the batch ran; the batch runs again one deadline at a time"
                );
            }
            Ok(Err(error)) => tracing::warn!(
                deadlines = ids.len(),
                %error,
                "deadline batch failed; it runs again one deadline at a time"
            ),
            Err(panicked) => tracing::warn!(
                deadlines = ids.len(),
                %panicked,
                "deadline batch panicked; it runs again one deadline at a time"
            ),
        }
        tx.rollback().await?;
        let still_held = sqlx::query_scalar(
            "SELECT id FROM outlast_deadline WHERE id = ANY($1) AND lease_token = $2",
        )
        .bind(&ids)
        .bind(lease_token)
        .fetch_all(&self.pool)
        .await?;
        Ok(Some(still_held))
    }

    async fn finish(&self, claim: Claim, outliving_panics: bool) -> Result<Outcome, sqlx::Error> {
        let id = claim.deadline.id;
        if claim.deadline.attempt > self.config.max_attempts {
            return self
                .fail(&claim, "the lease of the last attempt ended")
                .await;
        }
        let mut tx = self.pool.begin().await?;
        if let Err(error) = self
            .handle(&mut tx, &claim.deadline, outliving_panics)
            .await
        {
            tx.rollback().await?;
            if error.is::<Leave>() {
                return self.leave(&claim).await;
            }
            tracing::warn!(deadline = %id.0, attempt = claim.deadline.attempt, %error, "deadline handler failed");
            return self.retry_or_fail(&claim, &error.to_string()).await;
        }
        let done = sqlx::query("DELETE FROM outlast_deadline WHERE id = $1 AND lease_token = $2")
            .bind(id.0)
            .bind(claim.lease_token)
            .execute(&mut *tx)
            .await?;
        if done.rows_affected() == 1 {
            tx.commit().await?;
            Ok(Outcome::Completed(id))
        } else {
            tx.rollback().await?;
            tracing::warn!(deadline = %id.0, "deadline was taken over or cancelled while it ran");
            Ok(Outcome::Fenced(id))
        }
    }

    /// Runs deadlines until `shutdown` completes, as many at once as
    /// [`WorkerConfig::concurrency`] says. It takes them in one statement
    /// under one lease. With [`WorkerConfig::batch`] at 1 it runs each in a
    /// transaction of its own, so each commits, retries or fails alone; with
    /// a larger batch it runs each group in one transaction, as
    /// [`DeadlineHandler::handle_many`] says.
    ///
    /// A handler that panics is counted in [`DeadlineWorker::panics`], its
    /// transaction is rolled back, and its deadline is retried as if the
    /// handler had returned an error. A panic anywhere else in a step is
    /// counted too, and the deadlines it had taken and not finished wait for
    /// their lease to end. Either way the worker goes on.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        crate::worker::run_paced(
            self.config.poll_interval,
            shutdown,
            &self.panics,
            Some(&self.wake.0),
            || self.steps(),
        )
        .await;
    }

    async fn handle(
        &self,
        conn: &mut PgConnection,
        deadline: &Deadline,
        outliving_panics: bool,
    ) -> Result<(), BoxError> {
        if outliving_panics {
            self.panics
                .caught(self.handler.handle(conn, deadline))
                .await?
        } else {
            self.handler.handle(conn, deadline).await
        }
    }

    async fn claim(&self, at_most: usize) -> Result<(Vec<Claim>, Option<Duration>), sqlx::Error> {
        let lease_token = Uuid::new_v4();
        let rows: Vec<ClaimRow> = sqlx::query_as(include_str!("sql/deadline_claim.sql"))
            .bind(lease_token)
            .bind(self.config.lease.as_secs_f64())
            .bind(&self.kinds)
            .bind(i64::try_from(at_most).unwrap_or(i64::MAX))
            .bind(self.config.poll_interval.as_secs_f64().min(1e9))
            .fetch_all(&self.pool)
            .await?;
        let mut claims = Vec::with_capacity(rows.len());
        let mut next = None;
        for row in rows {
            match row {
                (Some(id), kind, payload, attempts, _) => claims.push(Claim {
                    deadline: Deadline {
                        id: DeadlineId(id),
                        kind: kind.unwrap_or_default(),
                        payload: payload.unwrap_or_default(),
                        attempt: attempts.unwrap_or_default().unsigned_abs(),
                    },
                    lease_token,
                }),
                (None, .., in_seconds) => {
                    next = in_seconds.and_then(|seconds| Duration::try_from_secs_f64(seconds).ok());
                }
            }
        }
        Ok((claims, next))
    }

    async fn retry_or_fail(&self, claim: &Claim, error: &str) -> Result<Outcome, sqlx::Error> {
        let attempt = claim.deadline.attempt;
        if attempt >= self.config.max_attempts {
            return self.fail(claim, error).await;
        }
        let retry_in = self.config.backoff.delay(attempt);
        let updated = sqlx::query(
            "UPDATE outlast_deadline \
             SET due_at = now() + make_interval(secs => $3), last_error = $4, \
                 lease_token = NULL, lease_until = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(claim.deadline.id.0)
        .bind(claim.lease_token)
        .bind(retry_in.as_secs_f64())
        .bind(error)
        .execute(&self.pool)
        .await?;
        Ok(if updated.rows_affected() == 1 {
            Outcome::Retrying {
                id: claim.deadline.id,
                attempt,
                retry_in,
            }
        } else {
            Outcome::Fenced(claim.deadline.id)
        })
    }

    async fn leave(&self, claim: &Claim) -> Result<Outcome, sqlx::Error> {
        let updated = sqlx::query(
            "UPDATE outlast_deadline \
             SET due_at = now() + make_interval(secs => $3), attempts = attempts - 1, \
                 lease_token = NULL, lease_until = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(claim.deadline.id.0)
        .bind(claim.lease_token)
        .bind(self.config.backoff.first.as_secs_f64())
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 1 {
            tracing::info!(deadline = %claim.deadline.id.0, kind = claim.deadline.kind, "deadline left to another worker");
            Ok(Outcome::Left(claim.deadline.id))
        } else {
            Ok(Outcome::Fenced(claim.deadline.id))
        }
    }

    async fn fail(&self, claim: &Claim, error: &str) -> Result<Outcome, sqlx::Error> {
        let updated = sqlx::query(
            "UPDATE outlast_deadline \
             SET failed_at = now(), last_error = $3, attempts = LEAST(attempts, $4), \
                 lease_token = NULL, lease_until = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(claim.deadline.id.0)
        .bind(claim.lease_token)
        .bind(error)
        .bind(i32::try_from(self.config.max_attempts).unwrap_or(i32::MAX))
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 1 {
            tracing::error!(deadline = %claim.deadline.id.0, attempts = claim.deadline.attempt, error, "deadline failed for good");
            Ok(Outcome::Failed(claim.deadline.id))
        } else {
            Ok(Outcome::Fenced(claim.deadline.id))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_extension_leaves_a_whole_lease_before_extend_up_to() {
        let extensions = |lease, up_to| {
            let config = WorkerConfig {
                lease: Duration::from_secs(lease),
                extend_up_to: up_to,
                ..WorkerConfig::default()
            };
            config.extensions()
        };
        let seconds = |n| Some(Duration::from_secs(n));

        assert_eq!(extensions(30, None), 0);
        assert_eq!(extensions(30, seconds(0)), 0);
        assert_eq!(extensions(30, seconds(30)), 0);
        assert_eq!(extensions(30, seconds(39)), 0);
        assert_eq!(extensions(30, seconds(40)), 1);
        assert_eq!(extensions(30, seconds(600)), 57);
        assert_eq!(extensions(0, seconds(600)), 0);
        assert!(extensions(30, Some(Duration::MAX)) > u128::from(u32::MAX));
    }
}
