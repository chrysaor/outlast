use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::deadline::{
    Backoff, BoxError, Deadline, DeadlineHandler, DeadlineId, DeadlineWorker, Leave, MIGRATIONS,
    Outcome, WorkerConfig, cancel, failed, late, overdue, run_again, schedule,
};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::{PgConnection, PgPool};
use tokio::sync::Notify;
use tokio::task::JoinSet;

fn take_one(left: &AtomicUsize) -> bool {
    let mut seen = left.load(Ordering::SeqCst);
    while seen > 0 {
        match left.compare_exchange(seen, seen - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(now) => seen = now,
        }
    }
    false
}

const EFFECT: &str = "CREATE TABLE effect (deadline_id uuid NOT NULL, worker text NOT NULL, attempt integer NOT NULL)";

async fn database() -> Postgres {
    Postgres::start_with(
        MIGRATIONS.iter().map(|m| m.sql).chain([EFFECT]),
        &[("track_commit_timestamp", "on")],
    )
    .await
}

#[derive(Clone)]
struct Probe {
    label: &'static str,
    kinds: Vec<String>,
    calls: Arc<AtomicUsize>,
    attempts: Arc<Mutex<Vec<u32>>>,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
    fail: bool,
    leave: bool,
    panics: Arc<AtomicUsize>,
}

impl Probe {
    fn new(label: &'static str) -> Probe {
        Probe {
            label,
            kinds: vec!["reminder".to_owned()],
            calls: Arc::default(),
            attempts: Arc::default(),
            entered: Arc::default(),
            release: None,
            fail: false,
            leave: false,
            panics: Arc::default(),
        }
    }

    fn panicking(self, times: usize) -> Probe {
        self.panics.store(times, Ordering::SeqCst);
        self
    }

    fn leaving(mut self) -> Probe {
        self.leave = true;
        self
    }

    fn held_until(mut self, release: &Arc<Notify>) -> Probe {
        self.release = Some(release.clone());
        self
    }

    fn failing(mut self) -> Probe {
        self.fail = true;
        self
    }

    fn knowing(mut self, kinds: &[&str]) -> Probe {
        self.kinds = kinds.iter().map(|k| (*k).to_owned()).collect();
        self
    }
}

impl DeadlineHandler for Probe {
    fn kinds(&self) -> Vec<String> {
        self.kinds.clone()
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.attempts.lock().unwrap().push(deadline.attempt);
        sqlx::query("INSERT INTO effect (deadline_id, worker, attempt) VALUES ($1, $2, $3)")
            .bind(deadline.id.0)
            .bind(self.label)
            .bind(i32::try_from(deadline.attempt)?)
            .execute(&mut *conn)
            .await?;
        self.entered.notify_one();
        if let Some(release) = &self.release {
            release.notified().await;
        }
        let panics = take_one(&self.panics);
        assert!(!panics, "the handler panicked");
        if self.fail {
            return Err("the handler refused".into());
        }
        if self.leave {
            return Err(Box::new(Leave));
        }
        Ok(())
    }
}

fn config(lease: Duration) -> WorkerConfig {
    {
        let mut changed = WorkerConfig::default();
        changed.lease = lease;
        changed.poll_interval = Duration::from_millis(20);
        changed.max_attempts = 4;
        changed.backoff = Backoff::new(Duration::from_secs(10), Duration::from_secs(60));
        changed.concurrency = 1;
        changed.batch = 1;
        changed
    }
}

async fn effects(pool: &PgPool) -> Vec<(String, i32)> {
    sqlx::query_as("SELECT worker, attempt FROM effect ORDER BY attempt, worker")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn make_due(pool: &PgPool) {
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 minute'")
        .execute(pool)
        .await
        .unwrap();
}

async fn seconds_until_due(pool: &PgPool, id: DeadlineId) -> f64 {
    sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM due_at - pg_xact_commit_timestamp(xmin))::float8 FROM outlast_deadline WHERE id = $1",
    )
    .bind(id.0)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn end_leases(pool: &PgPool) {
    sqlx::query("UPDATE outlast_deadline SET lease_until = now() - interval '1 minute' WHERE lease_until IS NOT NULL")
        .execute(pool)
        .await
        .unwrap();
}

async fn takes_over<H: DeadlineHandler>(worker: &DeadlineWorker<H>) -> Outcome {
    eventually("another worker to take the deadline over", || async {
        worker.run_once().await.unwrap()
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_racing_for_the_same_due_deadlines_run_each_one_once() {
    let db = database().await;
    let pool = db.pool().await;
    for n in 0..60 {
        schedule(&pool, "reminder", &n, Duration::ZERO)
            .await
            .unwrap();
    }
    make_due(&pool).await;
    let probe = Probe::new("any");
    let mut workers = JoinSet::new();
    for _ in 0..6 {
        let worker = DeadlineWorker::new(
            db.pool().await,
            probe.clone(),
            config(Duration::from_secs(30)),
        );
        workers.spawn(async move {
            let mut outcomes = Vec::new();
            while let Some(outcome) = worker.run_once().await.unwrap() {
                outcomes.push(outcome);
            }
            outcomes
        });
    }

    let mut joined = Vec::new();
    while let Some(ran) = workers.join_next().await {
        joined.push(ran);
    }
    let outcomes: Vec<Outcome> = joined.into_iter().flat_map(Result::unwrap).collect();

    assert_eq!(outcomes.len(), 60);
    assert!(outcomes.iter().all(|o| matches!(o, Outcome::Completed(_))));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 60);
    let distinct: i64 = sqlx::query_scalar("SELECT count(DISTINCT deadline_id) FROM effect")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(distinct, 60);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_whose_worker_died_while_running_it_is_taken_over_after_the_lease() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let never = Arc::new(Notify::new());
    let dying = Probe::new("dying").held_until(&never);
    let entered = dying.entered.clone();
    let lease = Duration::from_secs(60);
    let worker_a = DeadlineWorker::new(db.pool().await, dying, config(lease));
    let worker_b = DeadlineWorker::new(db.pool().await, Probe::new("heir"), config(lease));
    let running = tokio::spawn(async move { worker_a.run_once().await });
    within("the worker to enter the handler", entered.notified()).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());

    let before_the_lease_ends = worker_b.run_once().await.unwrap();
    assert_eq!(before_the_lease_ends, None);
    end_leases(&pool).await;
    let outcome = worker_b.run_once().await.unwrap();

    assert_eq!(outcome, Some(Outcome::Completed(id)));
    assert_eq!(effects(&pool).await, vec![("heir".to_owned(), 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_finishes_after_its_lease_was_taken_over_is_rejected_and_rolled_back() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let release_a = Arc::new(Notify::new());
    let release_b = Arc::new(Notify::new());
    let slow = Probe::new("slow").held_until(&release_a);
    let heir = Probe::new("heir").held_until(&release_b);
    let (entered_a, entered_b) = (slow.entered.clone(), heir.entered.clone());
    let lease = Duration::from_secs(60);
    let worker_a = DeadlineWorker::new(db.pool().await, slow, config(lease));
    let worker_b = DeadlineWorker::new(db.pool().await, heir, config(lease));
    let running_a = tokio::spawn(async move { worker_a.run_once().await });
    within(
        "the first worker to enter the handler",
        entered_a.notified(),
    )
    .await;
    end_leases(&pool).await;
    let running_b = tokio::spawn(async move { worker_b.run_once().await });
    within("the heir to enter the handler", entered_b.notified()).await;

    release_a.notify_one();
    let late = running_a.await;
    let held_by_the_heir: Result<bool, _> =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM outlast_deadline WHERE id = $1)")
            .bind(id.0)
            .fetch_one(&pool)
            .await;
    release_b.notify_one();
    let heir_outcome = running_b.await;

    assert_eq!(late.unwrap().unwrap(), Some(Outcome::Fenced(id)));
    assert!(held_by_the_heir.unwrap());
    assert_eq!(heir_outcome.unwrap().unwrap(), Some(Outcome::Completed(id)));
    assert_eq!(effects(&pool).await, vec![("heir".to_owned(), 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_runs_after_every_process_restarted() {
    let db = database().await;
    let pool = db.pool().await;
    let first_process = db.pool().await;
    let first_worker = DeadlineWorker::new(
        first_process.clone(),
        Probe::new("first"),
        config(Duration::from_secs(30)),
    );
    let running = tokio::spawn(async move { first_worker.run(std::future::pending()).await });
    schedule(&first_process, "reminder", "now", Duration::ZERO)
        .await
        .unwrap();
    let later = schedule(&first_process, "reminder", "later", Duration::from_secs(60))
        .await
        .unwrap();
    eventually("the first process to run the due deadline", || async {
        (!effects(&pool).await.is_empty()).then_some(())
    })
    .await;
    running.abort();
    let _ = running.await;
    first_process.close().await;

    make_due(&pool).await;
    let second_process = db.pool().await;
    let second_worker = DeadlineWorker::new(
        second_process,
        Probe::new("second"),
        config(Duration::from_secs(30)),
    );
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        second_worker
            .run(async {
                let _ = stopped.await;
            })
            .await
    });
    eventually("the second process to run the later deadline", || async {
        (effects(&pool).await.len() == 2).then_some(())
    })
    .await;
    let stopped = stop.send(());
    let ran = running.await;
    stopped.unwrap();
    ran.unwrap();

    assert_eq!(
        effects(&pool).await,
        vec![("first".to_owned(), 1), ("second".to_owned(), 1)]
    );
    assert!(!cancel(&pool, later).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_deadline_never_runs() {
    let db = database().await;
    let pool = db.pool().await;
    let probe = Probe::new("worker");
    let worker = DeadlineWorker::new(pool.clone(), probe.clone(), config(Duration::from_secs(30)));
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;

    let cancelled = cancel(&pool, id).await.unwrap();
    let outcome = worker.run_once().await.unwrap();

    assert!(cancelled);
    assert_eq!(outcome, None);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
    assert!(!cancel(&pool, id).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduling_and_cancelling_commit_and_roll_back_with_the_callers_transaction() {
    let db = database().await;
    let pool = db.pool().await;
    let worker = DeadlineWorker::new(
        pool.clone(),
        Probe::new("worker"),
        config(Duration::from_secs(30)),
    );

    let mut tx = pool.begin().await.unwrap();
    schedule(&mut *tx, "reminder", "rolled back", Duration::ZERO)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(worker.run_once().await.unwrap(), None);

    let mut tx = pool.begin().await.unwrap();
    let kept = schedule(&mut *tx, "reminder", "kept", Duration::ZERO)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    make_due(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    assert!(cancel(&mut *tx, kept).await.unwrap());
    tx.rollback().await.unwrap();
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some(Outcome::Completed(kept))
    );

    let mut tx = pool.begin().await.unwrap();
    let dropped = schedule(&mut *tx, "reminder", "cancelled", Duration::ZERO)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(cancel(&mut *tx, dropped).await.unwrap());
    tx.commit().await.unwrap();
    assert_eq!(worker.run_once().await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_cancelled_while_its_handler_runs_leaves_no_effect() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let release = Arc::new(Notify::new());
    let held = Probe::new("held").held_until(&release);
    let entered = held.entered.clone();
    let worker = DeadlineWorker::new(db.pool().await, held, config(Duration::from_secs(30)));
    let running = tokio::spawn(async move { worker.run_once().await });
    within("the worker to enter the handler", entered.notified()).await;

    let cancelled = cancel(&pool, id).await;
    release.notify_one();
    let outcome = running.await;

    assert!(cancelled.unwrap());
    assert_eq!(outcome.unwrap().unwrap(), Some(Outcome::Fenced(id)));
    assert!(effects(&pool).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_deadline_is_retried_with_growing_delays_across_restarts_until_it_is_failed() {
    let db = database().await;
    let pool = db.pool().await;
    let probe = Probe::new("worker").failing();
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let mut worker = DeadlineWorker::new(
        db.pool().await,
        probe.clone(),
        config(Duration::from_secs(30)),
    );

    for (attempt, delay) in [(1, 10.0), (2, 20.0), (3, 40.0)] {
        let outcome = worker.run_once().await.unwrap();
        let waits = seconds_until_due(&pool, id).await;
        let early = worker.run_once().await.unwrap();

        assert_eq!(
            outcome,
            Some(Outcome::Retrying {
                id,
                attempt,
                retry_in: Duration::from_secs_f64(delay)
            })
        );
        assert!(
            waits > delay - 5.0 && waits <= delay,
            "attempt {attempt} waits {waits}s"
        );
        assert_eq!(early, None);
        make_due(&pool).await;
        if attempt == 2 {
            worker = DeadlineWorker::new(
                db.pool().await,
                probe.clone(),
                config(Duration::from_secs(30)),
            );
        }
    }
    let last = worker.run_once().await.unwrap();
    make_due(&pool).await;
    let after_failing = worker.run_once().await.unwrap();

    assert_eq!(last, Some(Outcome::Failed(id)));
    assert_eq!(after_failing, None);
    assert_eq!(*probe.attempts.lock().unwrap(), vec![1, 2, 3, 4]);
    let listed = failed(&pool, 100).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
    assert_eq!(listed[0].kind, "reminder");
    assert_eq!(listed[0].payload, serde_json::json!("pay"));
    assert_eq!(listed[0].attempts, 4);
    assert_eq!(listed[0].last_error.as_deref(), Some("the handler refused"));
    assert!(failed(&pool, 0).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_whose_last_attempt_died_is_failed_without_running_again() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let lease = Duration::from_millis(300);
    let short = {
        let mut changed = config(lease);
        changed.max_attempts = 1;
        changed
    };
    let never = Arc::new(Notify::new());
    let dying = Probe::new("dying").held_until(&never);
    let entered = dying.entered.clone();
    let worker_a = DeadlineWorker::new(db.pool().await, dying, short);
    let heir = Probe::new("heir");
    let worker_b = DeadlineWorker::new(db.pool().await, heir.clone(), short);
    let running = tokio::spawn(async move { worker_a.run_once().await });
    within("the worker to enter the handler", entered.notified()).await;
    running.abort();
    let _ = running.await;

    let outcome = takes_over(&worker_b).await;

    assert_eq!(outcome, Outcome::Failed(id));
    assert_eq!(heir.calls.load(Ordering::SeqCst), 0);
    let failed = failed(&pool, 100).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].attempts, 1);
    assert_eq!(
        failed[0].last_error.as_deref(),
        Some("the lease of the last attempt ended")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_is_due_by_the_database_clock() {
    let db = database().await;
    let pool = db.pool().await;
    let worker = DeadlineWorker::new(
        pool.clone(),
        Probe::new("worker"),
        config(Duration::from_secs(30)),
    );

    let mut tx = pool.begin().await.unwrap();
    let id = schedule(&mut *tx, "reminder", "pay", Duration::from_secs(90))
        .await
        .unwrap();
    let due_by_the_database: bool = sqlx::query_scalar(
        "SELECT due_at = now() + interval '90 seconds' FROM outlast_deadline WHERE id = $1",
    )
    .bind(id.0)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let before = worker.run_once().await.unwrap();
    make_due(&pool).await;
    let after = worker.run_once().await.unwrap();

    assert!(due_by_the_database);
    assert_eq!(before, None);
    assert_eq!(after, Some(Outcome::Completed(id)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_leaves_deadlines_of_unknown_kinds_to_a_newer_worker() {
    let db = database().await;
    let pool = db.pool().await;
    let newer = schedule(&pool, "upgrade", "pay", Duration::ZERO)
        .await
        .unwrap();
    let known = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let old = DeadlineWorker::new(
        db.pool().await,
        Probe::new("old"),
        config(Duration::from_secs(30)),
    );
    let new = DeadlineWorker::new(
        db.pool().await,
        Probe::new("new").knowing(&["reminder", "upgrade"]),
        config(Duration::from_secs(30)),
    );

    let old_first = old.run_once().await.unwrap();
    let old_second = old.run_once().await.unwrap();
    let untouched: (i32, bool) =
        sqlx::query_as("SELECT attempts, lease_token IS NULL FROM outlast_deadline WHERE id = $1")
            .bind(newer.0)
            .fetch_one(&pool)
            .await
            .unwrap();
    let new_first = new.run_once().await.unwrap();

    assert_eq!(old_first, Some(Outcome::Completed(known)));
    assert_eq!(old_second, None);
    assert_eq!(untouched, (0, true));
    assert_eq!(new_first, Some(Outcome::Completed(newer)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_its_handler_leaves_waits_for_another_worker_without_using_an_attempt() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let old = DeadlineWorker::new(
        db.pool().await,
        Probe::new("old").leaving(),
        config(Duration::from_secs(30)),
    );
    let new = DeadlineWorker::new(
        db.pool().await,
        Probe::new("new"),
        config(Duration::from_secs(30)),
    );

    let left = old.run_once().await.unwrap();
    let waits = seconds_until_due(&pool, id).await;
    let untouched: (i32, bool, Option<String>) = sqlx::query_as(
        "SELECT attempts, lease_token IS NULL, last_error FROM outlast_deadline WHERE id = $1",
    )
    .bind(id.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    let early = new.run_once().await.unwrap();
    make_due(&pool).await;
    let taken = new.run_once().await.unwrap();

    assert_eq!(left, Some(Outcome::Left(id)));
    assert!(waits > 5.0 && waits <= 10.0, "waits {waits}s");
    assert_eq!(untouched, (0, true, None));
    assert_eq!(early, None);
    assert_eq!(taken, Some(Outcome::Completed(id)));
    assert_eq!(effects(&pool).await, vec![("new".to_owned(), 1)]);
    assert!(failed(&pool, 100).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overdue_counts_the_failed_deadlines_and_measures_the_oldest_that_is_due() {
    let db = database().await;
    let pool = db.pool().await;
    let nothing = overdue(&pool).await.unwrap();
    let failing = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let once = {
        let mut changed = config(Duration::from_secs(30));
        changed.max_attempts = 1;
        changed
    };
    let worker = DeadlineWorker::new(db.pool().await, Probe::new("worker").failing(), once);
    let failed = worker.run_once().await.unwrap();
    schedule(&pool, "reminder", "later", Duration::from_secs(3600))
        .await
        .unwrap();
    let late = schedule(&pool, "other", "late", Duration::ZERO)
        .await
        .unwrap();
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '90 seconds' WHERE id = $1")
        .bind(late.0)
        .execute(&pool)
        .await
        .unwrap();

    let found = overdue(&pool).await.unwrap();

    assert_eq!((nothing.failed, nothing.oldest), (0, None));
    assert_eq!(failed, Some(Outcome::Failed(failing)), "{failed:?}");
    assert_eq!(found.failed, 1);
    let oldest = found.oldest.unwrap();
    assert!(
        oldest >= Duration::from_secs(80) && oldest < Duration::from_secs(120),
        "{oldest:?}"
    );
}

async fn first_due_ago(pool: &PgPool, id: DeadlineId, seconds: f64) {
    sqlx::query(
        "UPDATE outlast_deadline SET due_at = now() - make_interval(secs => $2), \
                first_due_at = now() - make_interval(secs => $2) WHERE id = $1",
    )
    .bind(id.0)
    .bind(seconds)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_that_keeps_failing_is_overdue_since_it_was_first_due_however_often_it_is_retried()
 {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    first_due_ago(&pool, id, 90.0).await;
    let worker = DeadlineWorker::new(
        db.pool().await,
        Probe::new("worker").failing(),
        config(Duration::from_secs(30)),
    );

    let retried = worker.run_once().await.unwrap();
    let waits = seconds_until_due(&pool, id).await;
    let found = overdue(&pool).await.unwrap();

    assert!(
        matches!(retried, Some(Outcome::Retrying { .. })),
        "{retried:?}"
    );
    assert!(waits > 0.0, "{waits}");
    assert_eq!(found.failed, 0);
    let oldest = found.oldest.unwrap();
    assert!(
        oldest >= Duration::from_secs(80) && oldest < Duration::from_secs(120),
        "{oldest:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_written_before_its_first_due_time_was_kept_is_overdue_since_its_due_time() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE outlast_deadline SET first_due_at = NULL, due_at = now() - interval '90 seconds' \
         WHERE id = $1",
    )
    .bind(id.0)
    .execute(&pool)
    .await
    .unwrap();

    let oldest = overdue(&pool).await.unwrap().oldest.unwrap();
    let listed = late(&pool, Duration::from_secs(60), 10).await.unwrap();

    assert!(
        oldest >= Duration::from_secs(80) && oldest < Duration::from_secs(120),
        "{oldest:?}"
    );
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_lists_the_deadlines_first_due_longer_ago_than_an_age_oldest_first_and_no_more_than_the_limit()
 {
    let db = database().await;
    let pool = db.pool().await;
    let mut ids = Vec::new();
    for (payload, seconds) in [("young", 30.0), ("old", 200.0), ("older", 300.0)] {
        let id = schedule(&pool, "reminder", payload, Duration::ZERO)
            .await
            .unwrap();
        first_due_ago(&pool, id, seconds).await;
        ids.push(id);
    }
    schedule(&pool, "reminder", "later", Duration::from_secs(3600))
        .await
        .unwrap();
    let failing = schedule(&pool, "other", "failing", Duration::ZERO)
        .await
        .unwrap();
    first_due_ago(&pool, failing, 400.0).await;
    let once = {
        let mut changed = config(Duration::from_secs(30));
        changed.max_attempts = 1;
        changed
    };
    let probe = Probe::new("worker").failing();
    let gives_up = DeadlineWorker::new(db.pool().await, probe.clone().knowing(&["other"]), once);
    let retries = DeadlineWorker::new(db.pool().await, probe, config(Duration::from_secs(30)));
    let failed = gives_up.run_once().await.unwrap();
    let retried = retries.run_once().await.unwrap();

    let listed = late(&pool, Duration::from_secs(60), 10).await.unwrap();
    let two = late(&pool, Duration::from_secs(60), 2).await.unwrap();

    assert_eq!(failed, Some(Outcome::Failed(failing)), "{failed:?}");
    assert!(
        matches!(retried, Some(Outcome::Retrying { id, .. }) if id == ids[2]),
        "{retried:?}"
    );
    let waited: Vec<Duration> = listed.iter().map(|deadline| deadline.late).collect();
    assert!(
        waited[0] >= Duration::from_secs(390)
            && waited[1] >= Duration::from_secs(290)
            && waited[1] < Duration::from_secs(330)
            && waited[2] >= Duration::from_secs(190),
        "{waited:?}"
    );
    assert_eq!(
        listed
            .into_iter()
            .map(|deadline| (
                deadline.id,
                deadline.kind,
                deadline.payload,
                deadline.attempts,
                deadline.last_error,
                deadline.failed
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                failing,
                "other".to_owned(),
                serde_json::json!("failing"),
                1,
                Some("the handler refused".to_owned()),
                true
            ),
            (
                ids[2],
                "reminder".to_owned(),
                serde_json::json!("older"),
                1,
                Some("the handler refused".to_owned()),
                false
            ),
            (
                ids[1],
                "reminder".to_owned(),
                serde_json::json!("old"),
                0,
                None,
                false
            ),
        ]
    );
    assert_eq!(
        two.iter().map(|deadline| deadline.id).collect::<Vec<_>>(),
        vec![failing, ids[2]]
    );
}

async fn retry_of(pool: &PgPool, id: DeadlineId) -> Option<(i32, bool, f64, Option<String>)> {
    sqlx::query_as(
        "SELECT attempts, lease_token IS NULL AND lease_until IS NULL, \
                extract(epoch FROM due_at - pg_xact_commit_timestamp(xmin))::float8, last_error \
         FROM outlast_deadline WHERE id = $1 AND last_error IS NOT NULL",
    )
    .bind(id.0)
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn effects_by_deadline(pool: &PgPool) -> Vec<(uuid::Uuid, i32)> {
    sqlx::query_as("SELECT deadline_id, attempt FROM effect ORDER BY attempt")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_that_panics_is_retried_like_one_that_failed_and_the_worker_goes_on() {
    let db = database().await;
    let pool = db.pool().await;
    let worker = DeadlineWorker::new(
        db.pool().await,
        Probe::new("worker").panicking(1),
        config(Duration::from_secs(3600)),
    );
    let panics = worker.panics();
    let first = schedule(&pool, "reminder", "first", Duration::ZERO)
        .await
        .unwrap();
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 minute'")
        .execute(&pool)
        .await
        .unwrap();
    let next = schedule(&pool, "reminder", "next", Duration::ZERO)
        .await
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        worker
            .run(async {
                let _ = stopped.await;
            })
            .await
    });

    eventually("the worker to run the next deadline", || async {
        (effects_by_deadline(&pool).await == [(next.0, 1)]).then_some(())
    })
    .await;
    let (attempts, released, retry_in, error) =
        eventually("the retry of the deadline to be stored", || async {
            retry_of(&pool, first).await
        })
        .await;
    make_due(&pool).await;
    eventually("the worker to run the deadline of the panic", || async {
        (effects_by_deadline(&pool).await.len() == 2).then_some(())
    })
    .await;
    let stopped = stop.send(());
    let ran = running.await;

    stopped.unwrap();
    ran.unwrap();
    assert_eq!(attempts, 1);
    assert!(released, "the lease was kept");
    assert!((8.0..=10.0).contains(&retry_in), "retry in {retry_in}");
    assert_eq!(error.as_deref(), Some("panicked: the handler panicked"));
    assert_eq!(panics.count(), 1);
    assert_eq!(
        effects_by_deadline(&pool).await,
        vec![(next.0, 1), (first.0, 2)]
    );
    assert!(failed(&pool, 100).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_deadline_that_is_run_again_is_due_at_once_with_all_its_attempts() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    let waiting = schedule(&pool, "reminder", "later", Duration::from_secs(3600))
        .await
        .unwrap();
    let twice = {
        let mut changed = config(Duration::from_secs(30));
        changed.max_attempts = 2;
        changed
    };
    let refusing = DeadlineWorker::new(pool.clone(), Probe::new("refusing").failing(), twice);
    make_due_now(&pool, id).await;
    assert!(matches!(
        refusing.run_once().await.unwrap(),
        Some(Outcome::Retrying { .. })
    ));
    make_due_now(&pool, id).await;
    assert_eq!(
        refusing.run_once().await.unwrap(),
        Some(Outcome::Failed(id))
    );
    let stays_failed = refusing.run_once().await.unwrap();
    let late_however_young = late(&pool, Duration::from_secs(3600), 10).await.unwrap();

    let ran_again = run_again(&pool, id).await.unwrap();
    let a_second_time = run_again(&pool, id).await.unwrap();
    let one_that_did_not_fail = run_again(&pool, waiting).await.unwrap();
    let one_that_is_gone = run_again(&pool, DeadlineId(uuid::Uuid::new_v4()))
        .await
        .unwrap();
    let listed = failed(&pool, 100).await.unwrap();
    let first = refusing.run_once().await.unwrap();
    let healthy = Probe::new("healthy");
    make_due_now(&pool, id).await;
    let second = DeadlineWorker::new(pool.clone(), healthy.clone(), twice)
        .run_once()
        .await
        .unwrap();

    assert_eq!(stays_failed, None);
    assert_eq!(late_however_young.len(), 1);
    assert_eq!(late_however_young[0].id, id);
    assert!(late_however_young[0].failed);
    assert!(ran_again);
    assert!(!a_second_time);
    assert!(!one_that_did_not_fail);
    assert!(!one_that_is_gone);
    assert!(listed.is_empty());
    assert!(
        matches!(first, Some(Outcome::Retrying { id: retried, attempt: 1, .. }) if retried == id),
        "{first:?}"
    );
    assert_eq!(second, Some(Outcome::Completed(id)));
    assert_eq!(*healthy.attempts.lock().unwrap(), vec![2]);
}

async fn make_due_now(pool: &PgPool, id: DeadlineId) {
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 minute' WHERE id = $1")
        .bind(id.0)
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_running_worker_runs_as_many_deadlines_at_once_as_its_concurrency_and_each_once() {
    let db = database().await;
    let pool = db.pool().await;
    for _ in 0..8 {
        schedule(&pool, "reminder", &0, Duration::ZERO)
            .await
            .unwrap();
    }
    make_due(&pool).await;
    let release = Arc::new(Notify::new());
    let probe = Probe::new("w").held_until(&release);
    let worker = DeadlineWorker::new(db.pool().await, probe.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.concurrency = 4;
        changed
    });
    let stop = Arc::new(Notify::new());
    let stopping = stop.clone();
    let running = tokio::spawn(async move { worker.run(stopping.notified()).await });

    eventually("four handlers run at once", || async {
        (probe.calls.load(Ordering::SeqCst) == 4).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 4);

    eventually("every deadline ran", || async {
        release.notify_waiters();
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outlast_deadline")
            .fetch_one(&pool)
            .await
            .unwrap();
        (left == 0).then_some(())
    })
    .await;
    stop.notify_one();
    within("the worker stops", running).await.unwrap();

    let ran = effects_by_deadline(&pool).await;
    assert_eq!(ran.len(), 8);
    let mut ids: Vec<uuid::Uuid> = ran.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 8, "each deadline ran once: {ran:?}");
}

#[tokio::test]
async fn a_running_worker_wakes_at_the_due_time_it_saw_and_not_at_its_next_poll() {
    let db = database().await;
    let pool = db.pool().await;
    let probe = Probe::new("w");
    let worker = DeadlineWorker::new(db.pool().await, probe.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.poll_interval = Duration::from_secs(3600);
        changed
    });
    schedule(&pool, "reminder", &0, Duration::from_secs(2))
        .await
        .unwrap();
    let stop = Arc::new(Notify::new());
    let stopping = stop.clone();
    let running = tokio::spawn(async move { worker.run(stopping.notified()).await });

    eventually("the deadline ran at its due time", || async {
        (probe.calls.load(Ordering::SeqCst) == 1).then_some(())
    })
    .await;
    stop.notify_one();
    within("the worker stops", running).await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outlast_deadline")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

#[derive(Clone, Default)]
struct Batcher {
    batches: Arc<Mutex<Vec<usize>>>,
    alone: Arc<AtomicUsize>,
    running_alone: Arc<AtomicUsize>,
    most_alone_at_once: Arc<AtomicUsize>,
    batch_panics: Arc<AtomicUsize>,
    hold: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl Batcher {
    fn held(mut self, entered: &Arc<Notify>, release: &Arc<Notify>) -> Batcher {
        self.hold = Some((entered.clone(), release.clone()));
        self
    }

    fn panicking_in_batch(self, times: usize) -> Batcher {
        self.batch_panics.store(times, Ordering::SeqCst);
        self
    }

    async fn record(conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO effect (deadline_id, worker, attempt) VALUES ($1, 'b', $2)")
            .bind(deadline.id.0)
            .bind(i32::try_from(deadline.attempt)?)
            .execute(&mut *conn)
            .await?;
        if deadline.payload == 1 {
            return Err("the poisoned deadline failed".into());
        }
        if deadline.payload == 2 {
            return Err(Box::new(Leave));
        }
        Ok(())
    }
}

impl DeadlineHandler for Batcher {
    fn kinds(&self) -> Vec<String> {
        vec!["reminder".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        self.alone.fetch_add(1, Ordering::SeqCst);
        let running = self.running_alone.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_alone_at_once.fetch_max(running, Ordering::SeqCst);
        let recorded = Batcher::record(conn, deadline).await;
        sqlx::query("SELECT pg_sleep(0.02)")
            .execute(&mut *conn)
            .await?;
        self.running_alone.fetch_sub(1, Ordering::SeqCst);
        recorded
    }

    async fn handle_many(
        &self,
        conn: &mut PgConnection,
        deadlines: &[Deadline],
    ) -> Result<(), BoxError> {
        self.batches.lock().unwrap().push(deadlines.len());
        if let Some((entered, release)) = &self.hold {
            entered.notify_one();
            release.notified().await;
        }
        let panics = take_one(&self.batch_panics);
        assert!(!panics, "handle_many panicked");
        for deadline in deadlines {
            Batcher::record(conn, deadline).await?;
        }
        Ok(())
    }
}

async fn run_until_none_due(db: &Postgres, handler: Batcher, config: WorkerConfig) -> u64 {
    let pool = db.pool().await;
    let worker = DeadlineWorker::new(db.pool().await, handler, config);
    let panics = worker.panics();
    let stop = Arc::new(Notify::new());
    let stopping = stop.clone();
    let running = tokio::spawn(async move { worker.run(stopping.notified()).await });
    eventually("no deadline is due", || async {
        let due: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM outlast_deadline WHERE due_at <= now() AND failed_at IS NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        (due == 0).then_some(())
    })
    .await;
    stop.notify_one();
    within("the worker stops", running).await.unwrap();
    panics.count()
}

#[tokio::test]
async fn a_running_worker_hands_deadlines_to_handle_many_in_batches_of_at_most_its_batch() {
    let db = database().await;
    let pool = db.pool().await;
    for _ in 0..10 {
        schedule(&pool, "reminder", &0, Duration::ZERO)
            .await
            .unwrap();
    }
    make_due(&pool).await;
    let batcher = Batcher::default();
    run_until_none_due(&db, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.concurrency = 2;
        changed.batch = 4;
        changed
    })
    .await;

    let batches = batcher.batches.lock().unwrap().clone();
    assert_eq!(batches.iter().sum::<usize>(), 10, "{batches:?}");
    assert!(batches.iter().all(|&n| (2..=4).contains(&n)), "{batches:?}");
    assert_eq!(batcher.alone.load(Ordering::SeqCst), 0);
    let ran = effects_by_deadline(&pool).await;
    let mut ids: Vec<uuid::Uuid> = ran.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!((ran.len(), ids.len()), (10, 10), "each ran once: {ran:?}");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outlast_deadline")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn a_failed_batch_is_rolled_back_and_each_of_its_deadlines_runs_alone() {
    let db = database().await;
    let pool = db.pool().await;
    for _ in 0..3 {
        schedule(&pool, "reminder", &0, Duration::ZERO)
            .await
            .unwrap();
    }
    let poisoned = schedule(&pool, "reminder", &1, Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let batcher = Batcher::default();
    run_until_none_due(&db, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.batch = 8;
        changed
    })
    .await;

    assert_eq!(batcher.batches.lock().unwrap().clone(), vec![4]);
    assert_eq!(batcher.alone.load(Ordering::SeqCst), 4);
    let ran = effects_by_deadline(&pool).await;
    assert_eq!(ran.len(), 3, "only the three that succeeded alone: {ran:?}");
    assert!(
        ran.iter()
            .all(|(id, attempt)| *id != poisoned.0 && *attempt == 1)
    );
    let (attempts, error): (i32, Option<String>) =
        sqlx::query_as("SELECT attempts, last_error FROM outlast_deadline WHERE id = $1")
            .bind(poisoned.0)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(attempts, 1);
    assert_eq!(error.as_deref(), Some("the poisoned deadline failed"));
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outlast_deadline")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 1);
}

async fn none_left(pool: &PgPool) {
    eventually("every deadline is gone", || async {
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outlast_deadline")
            .fetch_one(pool)
            .await
            .unwrap();
        (left == 0).then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_cancelled_while_its_batch_ran_does_not_run_again_and_the_rest_run_alone() {
    let db = database().await;
    let pool = db.pool().await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(
            schedule(&pool, "reminder", &0, Duration::ZERO)
                .await
                .unwrap(),
        );
    }
    make_due(&pool).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let batcher = Batcher::default().held(&entered, &release);
    let worker = DeadlineWorker::new(db.pool().await, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.batch = 8;
        changed
    });
    let stop = Arc::new(Notify::new());
    let stopping = stop.clone();
    let running = tokio::spawn(async move { worker.run(stopping.notified()).await });

    within("the batch runs", entered.notified()).await;
    assert!(cancel(&pool, ids[1]).await.unwrap());
    release.notify_one();
    none_left(&pool).await;
    stop.notify_one();
    within("the worker stops", running).await.unwrap();

    assert_eq!(batcher.batches.lock().unwrap().clone(), vec![3]);
    assert_eq!(batcher.alone.load(Ordering::SeqCst), 2);
    let mut ran: Vec<uuid::Uuid> = effects_by_deadline(&pool)
        .await
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    ran.sort_unstable();
    let mut expected = vec![ids[0].0, ids[2].0];
    expected.sort_unstable();
    assert_eq!(ran, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_does_not_wait_for_a_deadline_a_caller_holds_so_the_caller_meets_no_deadlock() {
    let db = database().await;
    let pool = db.pool().await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(
            schedule(&pool, "reminder", &0, Duration::ZERO)
                .await
                .unwrap(),
        );
    }
    make_due(&pool).await;
    let lowest = ids.iter().map(|id| id.0).min().unwrap();
    let held = *ids[1..].iter().find(|id| id.0 != lowest).unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let batcher = Batcher::default().held(&entered, &release);
    let worker = DeadlineWorker::new(db.pool().await, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.batch = 8;
        changed
    });
    let stop = Arc::new(Notify::new());
    let stopping = stop.clone();
    let running = tokio::spawn(async move { worker.run(stopping.notified()).await });

    within("the batch runs", entered.notified()).await;
    let mut caller = pool.begin().await.unwrap();
    sqlx::query("SET LOCAL deadlock_timeout = '10ms'")
        .execute(&mut *caller)
        .await
        .unwrap();
    assert!(cancel(&mut *caller, held).await.unwrap());
    release.notify_one();
    someone_waits_for_a_lock(&pool).await;
    for id in ids.iter().filter(|id| **id != held) {
        let cancelled = cancel(&mut *caller, *id).await;
        assert!(cancelled.is_ok(), "the caller met {cancelled:?}");
    }
    caller.commit().await.unwrap();
    none_left(&pool).await;
    stop.notify_one();
    within("the worker stops", running).await.unwrap();

    let ran = effects_by_deadline(&pool).await;
    assert!(ran.iter().all(|(id, _)| *id != held.0), "{ran:?}");
}

async fn someone_waits_for_a_lock(pool: &PgPool) {
    eventually("a transaction to wait for a lock", || async {
        let waiting: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted)")
                .fetch_one(pool)
                .await
                .unwrap();
        waiting.then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_whose_handle_many_panicked_is_rolled_back_and_each_of_its_deadlines_runs_alone() {
    let db = database().await;
    let pool = db.pool().await;
    for _ in 0..3 {
        schedule(&pool, "reminder", &0, Duration::ZERO)
            .await
            .unwrap();
    }
    make_due(&pool).await;
    let batcher = Batcher::default().panicking_in_batch(1);
    let panics = run_until_none_due(&db, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.batch = 8;
        changed
    })
    .await;

    assert_eq!(panics, 1);
    assert_eq!(batcher.batches.lock().unwrap().clone(), vec![3]);
    assert_eq!(batcher.alone.load(Ordering::SeqCst), 3);
    let ran = effects_by_deadline(&pool).await;
    assert_eq!(ran.len(), 3, "{ran:?}");
    assert!(ran.iter().all(|(_, attempt)| *attempt == 1));
    none_left(&pool).await;
}

#[tokio::test]
async fn a_deadline_that_leaves_its_batch_is_left_alone_and_the_rest_complete() {
    let db = database().await;
    let pool = db.pool().await;
    for _ in 0..2 {
        schedule(&pool, "reminder", &0, Duration::ZERO)
            .await
            .unwrap();
    }
    let leaving = schedule(&pool, "reminder", &2, Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let batcher = Batcher::default();
    run_until_none_due(&db, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.batch = 8;
        changed
    })
    .await;

    assert_eq!(batcher.batches.lock().unwrap().clone(), vec![3]);
    assert_eq!(batcher.alone.load(Ordering::SeqCst), 3);
    let ran = effects_by_deadline(&pool).await;
    assert_eq!(ran.len(), 2, "{ran:?}");
    assert!(ran.iter().all(|(id, _)| *id != leaving.0));
    let (left, attempts, error): (i64, i32, Option<String>) = sqlx::query_as(
        "SELECT count(*) OVER (), attempts, last_error FROM outlast_deadline WHERE id = $1",
    )
    .bind(leaving.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((left, attempts, error), (1, 0, None));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_deadlines_of_a_failed_batch_run_alone_one_after_another() {
    let db = database().await;
    let pool = db.pool().await;
    for _ in 0..3 {
        schedule(&pool, "reminder", &0, Duration::ZERO)
            .await
            .unwrap();
    }
    schedule(&pool, "reminder", &1, Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let batcher = Batcher::default();
    run_until_none_due(&db, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.batch = 8;
        changed
    })
    .await;

    assert_eq!(batcher.alone.load(Ordering::SeqCst), 4);
    assert_eq!(batcher.most_alone_at_once.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_batch_whose_deadline_is_locked_for_a_moment_commits_without_running_again() {
    let db = database().await;
    let pool = db.pool().await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(
            schedule(&pool, "reminder", &0, Duration::ZERO)
                .await
                .unwrap(),
        );
    }
    make_due(&pool).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let batcher = Batcher::default().held(&entered, &release);
    let worker = DeadlineWorker::new(db.pool().await, batcher.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.batch = 8;
        changed
    });
    let stop = Arc::new(Notify::new());
    let stopping = stop.clone();
    let running = tokio::spawn(async move { worker.run(stopping.notified()).await });

    within("the batch runs", entered.notified()).await;
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM outlast_deadline WHERE id = $1 FOR UPDATE")
        .bind(ids[1].0)
        .execute(&mut *holder)
        .await
        .unwrap();
    tokio::time::pause();
    let (resumed, paused) = std::sync::mpsc::channel::<()>();
    let clock_stands_still =
        tokio::task::spawn_blocking(move || paused.recv_timeout(Duration::from_secs(60)));
    release.notify_one();
    within("the batch skips the locked deadline", async {
        loop {
            let skipped: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE state = 'idle in transaction' \
                   AND query LIKE '%DELETE FROM outlast_deadline WHERE id IN%')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if skipped {
                break;
            }
        }
    })
    .await;
    holder.commit().await.unwrap();
    tokio::time::resume();
    resumed.send(()).unwrap();
    clock_stands_still.await.unwrap().unwrap();
    none_left(&pool).await;
    stop.notify_one();
    within("the worker stops", running).await.unwrap();

    assert_eq!(batcher.batches.lock().unwrap().clone(), vec![3]);
    assert_eq!(batcher.alone.load(Ordering::SeqCst), 0);
    let ran = effects_by_deadline(&pool).await;
    assert_eq!(ran.len(), 3, "each ran once, in the batch: {ran:?}");
}

#[tokio::test]
async fn a_claim_reaches_the_deadlines_it_takes_through_an_index_however_many_wait() {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query(
        "INSERT INTO outlast_deadline (id, kind, payload, due_at) \
         SELECT gen_random_uuid(), 'many', '{}', now() - interval '1 minute' FROM generate_series(1, 20000)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE outlast_deadline")
        .execute(&pool)
        .await
        .unwrap();
    let plan = outlast_testkit::generic_plan(
        &pool,
        include_str!("../src/sql/deadline_claim.sql"),
        "gen_random_uuid(), 30, ARRAY['many'], 10, 1",
    )
    .await;
    assert!(
        plan.contains(" on outlast_deadline"),
        "the plan reads no table:\n{plan}"
    );
    assert!(
        !plan.contains("Seq Scan on outlast_deadline"),
        "the claim reads the whole table under a generic plan:\n{plan}"
    );
}

#[tokio::test]
async fn a_claim_planned_while_no_deadline_is_due_still_reaches_them_through_an_index() {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query(
        "INSERT INTO outlast_deadline (id, kind, payload, due_at) \
         SELECT gen_random_uuid(), 'many', '{}', now() + interval '1 hour' FROM generate_series(1, 20000)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE outlast_deadline")
        .execute(&pool)
        .await
        .unwrap();
    let plan = outlast_testkit::generic_plan(
        &pool,
        include_str!("../src/sql/deadline_claim.sql"),
        "gen_random_uuid(), 30, ARRAY['many'], 10, 1",
    )
    .await;
    assert!(
        plan.contains(" on outlast_deadline"),
        "the plan reads no table:\n{plan}"
    );
    assert!(
        !plan.contains("Seq Scan on outlast_deadline"),
        "a claim planned while nothing was due reads the whole table:\n{plan}"
    );
}

enum Signal {
    Local,
    Remote,
    Missed,
}

async fn wake_sleeping_worker(signal: Signal) {
    use outlast::deadline::{CHANNEL, Notifier, wake_on_notify};

    let db = database().await;
    let pool = db.pool().await;
    let mut options = WorkerConfig::default();
    if !matches!(signal, Signal::Missed) {
        options.poll_interval = Duration::from_secs(3600);
    }
    let worker = DeadlineWorker::new(db.pool().await, Probe::new("awake"), options);
    let wake = worker.wake();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (ready, waiting) = tokio::sync::oneshot::channel();
    schedule(&pool, "reminder", &0, Duration::from_secs(1800))
        .await
        .unwrap();
    let running = tokio::spawn(async move {
        worker
            .run(async {
                ready.send(()).unwrap();
                let _ = stopped.await;
            })
            .await;
    });
    within("the first claim to finish", waiting).await.unwrap();
    let (end, ended) = tokio::sync::oneshot::channel();
    let listener = if matches!(signal, Signal::Remote) {
        assert_eq!(CHANNEL, "outlast_deadline");
        let listening = db.pool().await;
        let signal = wake.clone();
        let task = tokio::spawn(async move {
            wake_on_notify(&listening, signal, async {
                let _ = ended.await;
            })
            .await
            .unwrap();
        });
        let connected = || async {
            sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_stat_activity WHERE state = 'idle' AND rtrim(query, ';') = 'LISTEN \"outlast_deadline\"'",
            ).fetch_optional(&pool).await.unwrap()
        };
        let first = eventually("a listening connection", connected).await;
        sqlx::query("SELECT pg_terminate_backend($1)")
            .bind(first)
            .execute(&pool)
            .await
            .unwrap();
        eventually("the listener to reconnect", || async {
            connected().await.filter(|pid| *pid != first)
        })
        .await;
        Some(task)
    } else {
        None
    };

    let mut tx = pool.begin().await.unwrap();
    let id = schedule(&mut *tx, "reminder", &1, Duration::ZERO)
        .await
        .unwrap();
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 hour' WHERE id = $1")
        .bind(id.0)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    match signal {
        Signal::Remote => Notifier::new(db.pool().await).notify(),
        Signal::Local => wake.wake(),
        Signal::Missed => {}
    }
    eventually("only the newly committed deadline to run", || async {
        (effects(&pool).await.len() == 1).then_some(())
    })
    .await;
    stop.send(()).unwrap();
    within("the worker to stop", running).await.unwrap();
    if let Some(task) = listener {
        end.send(()).unwrap();
        within("the listener to stop", task).await.unwrap();
    }
    let ran: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT deadline_id FROM effect")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(ran, [id.0]);
}

#[tokio::test]
async fn a_local_wake_interrupts_the_wait_for_a_later_deadline() {
    wake_sleeping_worker(Signal::Local).await;
}

#[tokio::test]
async fn a_deadline_notify_wakes_a_sleeping_worker_after_reconnect() {
    wake_sleeping_worker(Signal::Remote).await;
}

#[tokio::test]
async fn a_missed_wake_leaves_the_deadline_for_the_next_poll() {
    wake_sleeping_worker(Signal::Missed).await;
}
