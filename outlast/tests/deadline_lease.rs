use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use outlast::deadline::{
    BoxError, Deadline, DeadlineHandler, DeadlineId, DeadlineWorker, MIGRATIONS, Outcome,
    WorkerConfig, cancel, schedule,
};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgConnection, PgPool};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

const EFFECT: &str = "CREATE TABLE effect (deadline_id uuid NOT NULL, worker text NOT NULL)";
const HOUR: Duration = Duration::from_secs(3600);
const LEASE: Duration = Duration::from_secs(3);
const SHORT: Duration = Duration::from_millis(300);

async fn database(settings: &[(&str, &str)]) -> Postgres {
    Postgres::start_with(MIGRATIONS.iter().map(|m| m.sql).chain([EFFECT]), settings).await
}

fn config(lease: Duration, extend_up_to: Option<Duration>) -> WorkerConfig {
    let mut changed = WorkerConfig::default();
    changed.lease = lease;
    changed.extend_up_to = extend_up_to;
    changed.poll_interval = Duration::from_millis(20);
    changed
}

#[derive(Clone)]
struct Slow {
    name: &'static str,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
    computed: Arc<AtomicBool>,
}

impl Slow {
    fn new(name: &'static str) -> Slow {
        Slow {
            name,
            entered: Arc::default(),
            release: Arc::default(),
            calls: Arc::default(),
            computed: Arc::default(),
        }
    }
}

impl DeadlineHandler for Slow {
    fn kinds(&self) -> Vec<String> {
        ["slow", "computes", "loses its connection"]
            .map(str::to_owned)
            .to_vec()
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if deadline.kind == "loses its connection" {
            let ended = sqlx::query("SELECT pg_terminate_backend(pg_backend_pid())")
                .execute(&mut *conn)
                .await;
            assert!(ended.is_err());
            return Ok(());
        }
        sqlx::query("INSERT INTO effect (deadline_id, worker) VALUES ($1, $2)")
            .bind(deadline.id.0)
            .bind(self.name)
            .execute(&mut *conn)
            .await?;
        self.entered.notify_one();
        if deadline.kind == "computes" {
            while !self.computed.load(Ordering::SeqCst) {
                tokio::task::consume_budget().await;
            }
            return Ok(());
        }
        self.release.notified().await;
        Ok(())
    }

    async fn handle_many(
        &self,
        conn: &mut PgConnection,
        deadlines: &[Deadline],
    ) -> Result<(), BoxError> {
        for deadline in deadlines {
            sqlx::query("INSERT INTO effect (deadline_id, worker) VALUES ($1, $2)")
                .bind(deadline.id.0)
                .bind(self.name)
                .execute(&mut *conn)
                .await?;
        }
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

async fn due(pool: &PgPool, kind: &str) -> DeadlineId {
    let id = schedule(pool, kind, "work", Duration::ZERO).await.unwrap();
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 minute' WHERE id = $1")
        .bind(id.0)
        .execute(pool)
        .await
        .unwrap();
    id
}

async fn end_leases(pool: &PgPool) {
    sqlx::query(
        "UPDATE outlast_deadline SET lease_until = now() - interval '1 minute' \
         WHERE lease_until IS NOT NULL",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn leased(pool: &PgPool) -> Vec<DeadlineId> {
    sqlx::query_scalar("SELECT id FROM outlast_deadline WHERE lease_until > now() ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .map(DeadlineId)
        .collect()
}

async fn eventually_leased(pool: &PgPool, mut ids: Vec<DeadlineId>) {
    ids.sort_by_key(|id| id.0);
    eventually("the leases to be extended", || async {
        (leased(pool).await == ids).then_some(())
    })
    .await;
}

async fn effects(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT worker FROM effect ORDER BY worker")
        .fetch_all(pool)
        .await
        .unwrap()
}

fn run_once(worker: DeadlineWorker<Slow>) -> JoinHandle<Result<Option<Outcome>, sqlx::Error>> {
    tokio::spawn(async move { worker.run_once().await })
}

struct Running {
    stop: Arc<Notify>,
    task: JoinHandle<()>,
}

impl Running {
    fn start(worker: DeadlineWorker<Slow>) -> Running {
        let stop = Arc::new(Notify::new());
        let stopping = stop.clone();
        let task = tokio::spawn(async move { worker.run(stopping.notified()).await });
        Running { stop, task }
    }

    async fn stop(self) {
        self.stop.notify_one();
        within("the worker to stop", self.task).await.unwrap();
    }
}

async fn takes_over(pool: &PgPool, name: &'static str) -> Outcome {
    let heir = Slow::new(name);
    let worker = DeadlineWorker::new(pool.clone(), heir.clone(), config(HOUR, None));
    eventually("another worker to take the deadline over", || async {
        heir.release.notify_one();
        worker.run_once().await.unwrap()
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_that_runs_longer_than_its_lease_keeps_its_deadline_and_commits_once() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let id = due(&pool, "slow").await;
    let slow = Slow::new("first");
    let running = run_once(DeadlineWorker::new(
        db.pool().await,
        slow.clone(),
        config(LEASE, Some(HOUR)),
    ));
    within("the handler to start", slow.entered.notified()).await;

    for _ in 0..2 {
        end_leases(&pool).await;
        eventually_leased(&pool, vec![id]).await;
    }
    let heir = Slow::new("heir");
    let other = DeadlineWorker::new(pool.clone(), heir.clone(), config(LEASE, None));
    let taken = other.run_once().await.unwrap();
    slow.release.notify_one();
    let outcome = within("the handler to end", running).await.unwrap();

    assert_eq!(taken, None);
    assert_eq!(outcome.unwrap(), Some(Outcome::Completed(id)));
    assert_eq!(effects(&pool).await, ["first"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_that_runs_longer_than_its_lease_is_extended_whole_in_one_statement() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let ids = vec![
        due(&pool, "slow").await,
        due(&pool, "slow").await,
        due(&pool, "slow").await,
    ];
    let slow = Slow::new("batch");
    let mut batched = config(LEASE, Some(HOUR));
    batched.batch = 8;
    let running = Running::start(DeadlineWorker::new(db.pool().await, slow.clone(), batched));
    within("the batch to start", slow.entered.notified()).await;

    end_leases(&pool).await;
    eventually_leased(&pool, ids).await;
    let transactions: i64 =
        sqlx::query_scalar("SELECT count(DISTINCT xmin::text) FROM outlast_deadline")
            .fetch_one(&pool)
            .await
            .unwrap();
    slow.release.notify_one();
    eventually("the batch to commit", || async {
        (effects(&pool).await.len() == 3).then_some(())
    })
    .await;
    running.stop().await;

    assert_eq!(transactions, 1);
    assert_eq!(slow.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_whose_end_failed_is_no_longer_extended_while_its_neighbour_runs() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    due(&pool, "loses its connection").await;
    let neighbour = due(&pool, "slow").await;
    let slow = Slow::new("neighbour");
    let mut two = config(LEASE, Some(HOUR));
    two.concurrency = 2;
    let running = Running::start(DeadlineWorker::new(db.pool().await, slow.clone(), two));
    within("the neighbour to start", slow.entered.notified()).await;

    eventually("only the neighbour to be extended", || async {
        end_leases(&pool).await;
        eventually("an extension", || async {
            (!leased(&pool).await.is_empty()).then_some(())
        })
        .await;
        (leased(&pool).await == [neighbour]).then_some(())
    })
    .await;
    slow.release.notify_one();
    eventually("the neighbour to commit", || async {
        (effects(&pool).await == ["neighbour"]).then_some(())
    })
    .await;
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_that_hangs_gives_its_deadline_up_after_extend_up_to_and_is_fenced() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let id = due(&pool, "slow").await;
    let hung = Slow::new("hung");
    let running = run_once(DeadlineWorker::new(
        db.pool().await,
        hung.clone(),
        config(SHORT, Some(SHORT * 3)),
    ));
    within("the handler to start", hung.entered.notified()).await;

    let heir = takes_over(&pool, "heir").await;
    hung.release.notify_one();
    let late = within("the hung handler to end", running).await.unwrap();

    assert_eq!(heir, Outcome::Completed(id));
    assert_eq!(late.unwrap(), Some(Outcome::Fenced(id)));
    assert_eq!(effects(&pool).await, ["heir"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_died_no_longer_extends_and_its_deadline_is_taken_over_after_the_lease() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let id = due(&pool, "slow").await;
    let slow = Slow::new("dead");
    let running = run_once(DeadlineWorker::new(
        db.pool().await,
        slow.clone(),
        config(SHORT, Some(HOUR)),
    ));
    within("the handler to start", slow.entered.notified()).await;
    end_leases(&pool).await;
    eventually_leased(&pool, vec![id]).await;

    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    let heir = takes_over(&pool, "heir").await;

    assert_eq!(heir, Outcome::Completed(id));
    assert_eq!(effects(&pool).await, ["heir"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extension_skips_a_deadline_a_caller_is_cancelling_and_extends_the_others() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let (held, other) = (due(&pool, "slow").await, due(&pool, "slow").await);
    let slow = Slow::new("batch");
    let mut batched = config(LEASE, Some(HOUR));
    batched.batch = 8;
    let running = Running::start(DeadlineWorker::new(db.pool().await, slow.clone(), batched));
    within("the batch to start", slow.entered.notified()).await;

    let caller = eventually("a caller to hold a deadline whose lease ended", || async {
        end_leases(&pool).await;
        let mut caller = pool.begin().await.unwrap();
        assert!(cancel(&mut *caller, held).await.unwrap());
        (!leased(&pool).await.contains(&held)).then_some(caller)
    })
    .await;
    end_lease_of(&pool, other).await;
    eventually_leased(&pool, vec![other]).await;
    caller.rollback().await.unwrap();
    eventually_leased(&pool, vec![held, other]).await;
    slow.release.notify_one();
    eventually("the batch to commit", || async {
        (effects(&pool).await.len() == 2).then_some(())
    })
    .await;
    running.stop().await;
}

async fn end_lease_of(pool: &PgPool, id: DeadlineId) {
    sqlx::query(
        "UPDATE outlast_deadline SET lease_until = now() - interval '1 minute' WHERE id = $1",
    )
    .bind(id.0)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_lost_a_deadline_does_not_extend_the_lease_of_the_worker_that_took_it() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let (lost, kept) = (due(&pool, "slow").await, due(&pool, "slow").await);
    let slow = Slow::new("batch");
    let mut batched = config(LEASE, Some(HOUR));
    batched.batch = 8;
    let worker = DeadlineWorker::new(db.pool().await, slow.clone(), batched);
    let running = tokio::spawn(async move { worker.run(std::future::pending()).await });
    within("the batch to start", slow.entered.notified()).await;

    sqlx::query(
        "UPDATE outlast_deadline SET lease_until = now() - interval '1 minute', \
         lease_token = CASE WHEN id = $1 THEN gen_random_uuid() ELSE lease_token END",
    )
    .bind(lost.0)
    .execute(&pool)
    .await
    .unwrap();
    eventually("an extension", || async {
        (!leased(&pool).await.is_empty()).then_some(())
    })
    .await;

    assert_eq!(leased(&pool).await, [kept]);
    running.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_that_computes_and_yields_only_when_its_budget_is_spent_is_extended() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let id = due(&pool, "computes").await;
    let slow = Slow::new("computes");
    let running = run_once(DeadlineWorker::new(
        db.pool().await,
        slow.clone(),
        config(LEASE, Some(HOUR)),
    ));
    within("the handler to start", slow.entered.notified()).await;

    end_leases(&pool).await;
    eventually_leased(&pool, vec![id]).await;
    slow.computed.store(true, Ordering::SeqCst);
    let outcome = within("the handler to end", running).await.unwrap();

    assert_eq!(outcome.unwrap(), Some(Outcome::Completed(id)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extension_that_waits_for_a_locked_table_holds_one_connection_however_long_it_waits() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let id = due(&pool, "slow").await;
    let slow = Slow::new("patient");
    let running = run_once(DeadlineWorker::new(
        db.pool().await,
        slow.clone(),
        config(SHORT, Some(HOUR)),
    ));
    within("the handler to start", slow.entered.notified()).await;

    let mut maintenance = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE outlast_deadline IN SHARE MODE")
        .execute(&mut *maintenance)
        .await
        .unwrap();
    let waiting = eventually("an extension to wait for six intervals", || async {
        let (waiting, long): (i64, Option<bool>) = sqlx::query_as(
            "SELECT count(*), max(clock_timestamp() - query_start) > interval '600 ms' \
             FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        long.unwrap_or(false).then_some(waiting)
    })
    .await;
    maintenance.rollback().await.unwrap();
    eventually_leased(&pool, vec![id]).await;
    slow.release.notify_one();
    let outcome = within("the handler to end", running).await.unwrap();

    assert_eq!(waiting, 1);
    assert_eq!(outcome.unwrap(), Some(Outcome::Completed(id)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_without_a_free_connection_extends_nothing_and_is_fenced() {
    let db = database(&[]).await;
    let pool = db.pool().await;
    let id = due(&pool, "slow").await;
    let single = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let slow = Slow::new("starved");
    let running = run_once(DeadlineWorker::new(
        single,
        slow.clone(),
        config(SHORT, Some(HOUR)),
    ));
    within("the handler to start", slow.entered.notified()).await;

    let heir = takes_over(&pool, "heir").await;
    slow.release.notify_one();
    let late = within("the starved handler to end", running).await.unwrap();

    assert_eq!(heir, Outcome::Completed(id));
    assert_eq!(late.unwrap(), Some(Outcome::Fenced(id)));
    assert_eq!(effects(&pool).await, ["heir"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_at_a_stricter_isolation_level_extends_nothing_and_commits() {
    for level in ["repeatable read", "serializable"] {
        let db = database(&[("default_transaction_isolation", level)]).await;
        let pool = db.pool().await;
        let id = due(&pool, "slow").await;
        let slow = Slow::new("strict");
        let running = run_once(DeadlineWorker::new(
            db.pool().await,
            slow.clone(),
            config(LEASE, Some(HOUR)),
        ));
        within("the handler to start", slow.entered.notified()).await;

        eventually("the worker to try an extension", || async {
            let tried: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE state = 'idle' \
                 AND query LIKE 'WITH extended AS%')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            tried.then_some(())
        })
        .await;
        slow.release.notify_one();
        let outcome = within("the handler to end", running).await.unwrap();

        assert_eq!(outcome.unwrap(), Some(Outcome::Completed(id)), "{level}");
        assert_eq!(effects(&pool).await, ["strict"]);
    }
}
