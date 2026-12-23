use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use outlast::deadline::{
    Backoff, BoxError, Deadline, DeadlineHandler, DeadlineId, DeadlineWorker, Outcome,
    WorkerConfig, cancel, schedule,
};
use outlast::outbox::{Dispatcher, DispatcherConfig, Message, Transport, publish};
use outlast::saga::{Delivery, Error, Saga, Step, deliver};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

const EFFECT: &str =
    "CREATE TABLE effect (n bigint GENERATED ALWAYS AS IDENTITY, note text NOT NULL)";

async fn database() -> Postgres {
    Postgres::start(outlast::migrations().iter().map(|m| m.sql).chain([EFFECT])).await
}

fn config() -> WorkerConfig {
    let mut changed = WorkerConfig::default();
    changed.lease = Duration::from_secs(3600);
    changed.poll_interval = Duration::from_millis(20);
    changed.max_attempts = 2;
    changed.backoff = Backoff::new(Duration::from_secs(3600), Duration::from_secs(3600));
    changed
}

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    CancelsItself,
    PanicsInAStatement,
    PanicsWithItsLock,
    Refuses,
}

#[derive(Clone)]
struct Handler {
    fault: Fault,
    field: Arc<Mutex<()>>,
    shown: Arc<AtomicBool>,
}

impl Handler {
    fn new(fault: Fault) -> Handler {
        Handler {
            fault,
            field: Arc::default(),
            shown: Arc::default(),
        }
    }
}

async fn record(conn: &mut PgConnection, note: &str) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO effect (note) VALUES ($1)")
        .bind(note)
        .execute(conn)
        .await
        .map(|_| ())
}

async fn panic_in_a_statement(conn: &mut PgConnection) {
    let mut statement = std::pin::pin!(sqlx::query("SELECT pg_sleep(0.5)").execute(conn));
    let mut polls = 0;
    poll_fn(|context| {
        assert!(statement.as_mut().poll(context).is_pending());
        polls += 1;
        assert!(polls < 2, "the statement is still running");
        context.waker().wake_by_ref();
        Poll::<()>::Pending
    })
    .await;
}

impl DeadlineHandler for Handler {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let note: String = deadline.payload()?;
        record(&mut *conn, &note).await?;
        let faulty = note == "faulty";
        match self.fault {
            Fault::CancelsItself if faulty => {
                assert!(cancel(&mut *conn, deadline.id).await?);
            }
            Fault::PanicsInAStatement if faulty => panic_in_a_statement(conn).await,
            Fault::PanicsWithItsLock => {
                let _held = self.field.lock().unwrap();
                assert!(!faulty, "the handler panicked with its lock held");
            }
            Fault::Refuses if faulty => {
                return Err(Box::new(PanicsWhenShown(self.shown.clone())));
            }
            _ => {}
        }
        Ok(())
    }
}

async fn due(pool: &PgPool, note: &str, seconds_ago: f64) -> DeadlineId {
    let mut tx = pool.begin().await.unwrap();
    let id = schedule(&mut *tx, "note", note, Duration::ZERO)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE outlast_deadline SET due_at = now() - make_interval(secs => $2) WHERE id = $1",
    )
    .bind(id.0)
    .bind(seconds_ago)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    id
}

async fn notes(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT note FROM effect ORDER BY n")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[derive(Debug, PartialEq)]
struct Kept {
    attempts: i32,
    leased: bool,
    failed: bool,
    last_error: Option<String>,
}

async fn kept(pool: &PgPool, id: DeadlineId) -> Option<Kept> {
    let row: Option<(i32, bool, bool, Option<String>)> = sqlx::query_as(
        "SELECT attempts, lease_token IS NOT NULL, failed_at IS NOT NULL, last_error \
         FROM outlast_deadline WHERE id = $1",
    )
    .bind(id.0)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.map(|(attempts, leased, failed, last_error)| Kept {
        attempts,
        leased,
        failed,
        last_error,
    })
}

async fn end_leases(pool: &PgPool) {
    sqlx::query("UPDATE outlast_deadline SET lease_until = now() - interval '1 minute'")
        .execute(pool)
        .await
        .unwrap();
}

struct Running {
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
    panics: outlast::outbox::Panics,
}

impl Running {
    fn start(worker: DeadlineWorker<Handler>) -> Running {
        let panics = worker.panics();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move { worker.run(async { drop(stopped.await) }).await });
        Running { stop, task, panics }
    }

    async fn stop(self) -> u64 {
        self.stop.send(()).unwrap();
        within("the worker to stop", self.task).await.unwrap();
        self.panics.count()
    }
}

#[tokio::test]
async fn a_worker_takes_the_deadline_that_was_due_first() {
    let db = database().await;
    let pool = db.pool().await;
    for (note, seconds_ago) in [("second", 20.0), ("third", 10.0), ("first", 30.0)] {
        due(&pool, note, seconds_ago).await;
    }
    let worker = DeadlineWorker::new(pool.clone(), Handler::new(Fault::None), config());

    while worker.run_once().await.unwrap().is_some() {}

    assert_eq!(notes(&pool).await, ["first", "second", "third"]);
}

#[tokio::test]
async fn a_deadline_that_its_handler_cancels_is_rolled_back_and_runs_again_until_it_is_failed() {
    let db = database().await;
    let pool = db.pool().await;
    let id = due(&pool, "faulty", 10.0).await;
    let worker = DeadlineWorker::new(pool.clone(), Handler::new(Fault::CancelsItself), config());
    let leased = |attempts| Kept {
        attempts,
        leased: true,
        failed: false,
        last_error: None,
    };

    let first = worker.run_once().await.unwrap();
    let after_the_first = kept(&pool, id).await;
    let while_leased = worker.run_once().await.unwrap();
    end_leases(&pool).await;
    let second = worker.run_once().await.unwrap();
    let after_the_second = kept(&pool, id).await;
    end_leases(&pool).await;
    let last = worker.run_once().await.unwrap();

    assert_eq!(first, Some(Outcome::Fenced(id)));
    assert_eq!(after_the_first, Some(leased(1)));
    assert_eq!(while_leased, None);
    assert_eq!(second, Some(Outcome::Fenced(id)));
    assert_eq!(after_the_second, Some(leased(2)));
    assert_eq!(last, Some(Outcome::Failed(id)));
    assert!(notes(&pool).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_that_panics_in_the_middle_of_a_statement_is_rolled_back_and_retried() {
    for batch in [1, 8] {
        let db = database().await;
        let pool = db.pool().await;
        let faulty = due(&pool, "faulty", 10.0).await;
        due(&pool, "next", 5.0).await;
        let mut changed = config();
        changed.batch = batch;
        let running = Running::start(DeadlineWorker::new(
            db.pool().await,
            Handler::new(Fault::PanicsInAStatement),
            changed,
        ));

        eventually("the retry to be stored and the next to run", || async {
            let stored = kept(&pool, faulty)
                .await
                .is_some_and(|row| row.last_error.is_some());
            (stored && notes(&pool).await == ["next"]).then_some(())
        })
        .await;
        let panics = running.stop().await;

        assert_eq!(panics, if batch == 1 { 1 } else { 2 });
        assert_eq!(
            kept(&pool, faulty).await,
            Some(Kept {
                attempts: 1,
                leased: false,
                failed: false,
                last_error: Some("panicked: the statement is still running".to_owned()),
            })
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lock_that_a_handler_held_when_it_panicked_stays_poisoned_for_the_next_runs() {
    let db = database().await;
    let pool = db.pool().await;
    due(&pool, "faulty", 10.0).await;
    let next = due(&pool, "next", 5.0).await;
    let running = Running::start(DeadlineWorker::new(
        db.pool().await,
        Handler::new(Fault::PanicsWithItsLock),
        config(),
    ));

    let error = eventually("the next deadline to fail too", || async {
        kept(&pool, next).await.and_then(|row| row.last_error)
    })
    .await;
    let panics = running.stop().await;

    assert!(error.contains("PoisonError"), "{error}");
    assert_eq!(panics, 2);
    assert!(notes(&pool).await.is_empty());
}

#[derive(Default)]
struct PanickingTransport(Mutex<()>);

impl Transport for PanickingTransport {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, _: &Message) -> Result<(), BoxError> {
        let _held = self.0.lock().map_err(|poisoned| poisoned.to_string())?;
        panic!("the transport panicked");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lock_that_a_transport_held_when_it_panicked_stays_poisoned_for_the_next_sends() {
    let db = database().await;
    let pool = db.pool().await;
    publish(&pool, "k", "note", &1).await.unwrap();
    let mut config = DispatcherConfig::default();
    config.poll_interval = Duration::from_millis(20);
    config.backoff = Backoff::new(Duration::from_millis(20), Duration::from_millis(20));
    let dispatcher = Dispatcher::new(db.pool().await, PanickingTransport::default(), config);
    let panics = dispatcher.panics();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move { dispatcher.run(async { drop(stopped.await) }).await });

    let error = eventually("a later send to meet the lock", || async {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT last_error FROM outlast_outbox WHERE attempts > 1",
        )
        .fetch_optional(&pool)
        .await
        .unwrap()
        .flatten()
        .filter(|error| error.contains("poisoned"))
    })
    .await;
    drop(stop);
    within("the dispatcher to stop", running).await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outlast_outbox")
        .fetch_one(&pool)
        .await
        .unwrap();

    assert!(error.contains("poisoned lock"), "{error}");
    assert_eq!(panics.count(), 1);
    assert_eq!(left, 1);
}

#[derive(Debug)]
struct PanicsWhenShown(Arc<AtomicBool>);

impl std::fmt::Display for PanicsWhenShown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        assert!(self.0.swap(true, Ordering::SeqCst), "the error panicked");
        f.write_str("the handler refused")
    }
}

impl std::error::Error for PanicsWhenShown {}

#[tokio::test]
async fn a_worker_outlives_a_panic_outside_its_handler_and_the_deadline_waits_for_its_lease() {
    let db = database().await;
    let pool = db.pool().await;
    let faulty = due(&pool, "faulty", 10.0).await;
    let worker = DeadlineWorker::new(db.pool().await, Handler::new(Fault::Refuses), config());
    let running = Running::start(worker);

    eventually("the panic to be counted", || async {
        (running.panics.count() == 1).then_some(())
    })
    .await;
    due(&pool, "next", 5.0).await;
    eventually("the next deadline to run", || async {
        (notes(&pool).await == ["next"]).then_some(())
    })
    .await;
    let after_the_panic = kept(&pool, faulty).await;
    end_leases(&pool).await;
    let error = eventually("the deadline of the panic to run again", || async {
        kept(&pool, faulty).await.and_then(|row| row.last_error)
    })
    .await;
    let panics = running.stop().await;

    assert_eq!(
        after_the_panic,
        Some(Kept {
            attempts: 1,
            leased: true,
            failed: false,
            last_error: None,
        })
    );
    assert_eq!(error, "the handler refused");
    assert_eq!(panics, 1);
}

fn is_a_deadlock(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .is_some_and(|code| code == "40P01")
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
async fn two_publishers_that_deadlock_lose_one_transaction_whole_and_it_can_run_again() {
    async fn publish_both(
        pool: &PgPool,
        from: &str,
        keys: [&str; 2],
        meet: Option<&tokio::sync::Barrier>,
    ) -> Result<(), sqlx::Error> {
        let mut tx = pool.begin().await?;
        publish(&mut *tx, keys[0], "note", from).await?;
        if let Some(meet) = meet {
            meet.wait().await;
        }
        publish(&mut *tx, keys[1], "note", from).await?;
        tx.commit().await
    }

    let db = database().await;
    let pool = db.pool().await;
    let meet = tokio::sync::Barrier::new(2);

    let (a, b) = within("the deadlock to end", async {
        tokio::join!(
            publish_both(&pool, "a", ["k1", "k2"], Some(&meet)),
            publish_both(&pool, "b", ["k2", "k1"], Some(&meet)),
        )
    })
    .await;
    let (lost, won, keys, error) = match (a, b) {
        (Err(error), Ok(())) => ("a", "b", ["k1", "k2"], error),
        (Ok(()), Err(error)) => ("b", "a", ["k2", "k1"], error),
        both => panic!("one of the two loses: {both:?}"),
    };
    let published = || async {
        sqlx::query_as::<_, (String, String)>(
            "SELECT payload #>> '{}', key FROM outlast_outbox ORDER BY id",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let after_the_deadlock = published().await;
    let again = publish_both(&pool, lost, keys, None).await;

    assert!(is_a_deadlock(&error), "{error}");
    assert_eq!(after_the_deadlock.len(), 2);
    assert!(after_the_deadlock.iter().all(|(from, _)| from == won));
    again.unwrap();
    assert_eq!(published().await.len(), 4);
}

struct Counter(AtomicUsize);

impl Saga for Counter {
    const KIND: &'static str = "counter";
    type State = u64;
    type Message = String;
    type Effect = String;

    fn id(&self, message: &String) -> String {
        message.clone()
    }

    fn start(&self, _: &String) -> Option<Step<u64, String>> {
        Some(Step::to(0))
    }

    fn handle(&self, state: u64, message: &String) -> Step<u64, String> {
        Step::to(state + 1).effect(message.clone())
    }

    fn timeout(&self, state: u64) -> Step<u64, String> {
        Step::to(state)
    }

    async fn perform(&self, conn: &mut PgConnection, note: String) -> Result<(), BoxError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        record(conn, &note).await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_steps_that_deadlock_lose_one_whole_and_its_message_is_handled_when_it_comes_again() {
    let db = database().await;
    let pool = db.pool().await;
    let saga = Counter(AtomicUsize::new(0));
    for id in ["s1", "s2"] {
        let mut tx = pool.begin().await.unwrap();
        let _ = deliver(&mut tx, &saga, Uuid::new_v4(), &id.to_owned())
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let ids = [Uuid::new_v4(), Uuid::new_v4()];
    let mut first = pool.begin().await.unwrap();
    let mut second = pool.begin().await.unwrap();
    let _ = deliver(&mut first, &saga, Uuid::new_v4(), &"s1".to_owned())
        .await
        .unwrap();
    let _ = deliver(&mut second, &saga, Uuid::new_v4(), &"s2".to_owned())
        .await
        .unwrap();
    let (to_s2, to_s1) = ("s2".to_owned(), "s1".to_owned());

    let (a, b) = within("the deadlock to end", async {
        tokio::join!(
            async {
                let step = deliver(&mut first, &saga, ids[0], &to_s2).await;
                if step.is_ok() {
                    first.commit().await.unwrap();
                } else {
                    first.rollback().await.unwrap();
                }
                step
            },
            async {
                someone_waits_for_a_lock(&pool).await;
                let step = deliver(&mut second, &saga, ids[1], &to_s1).await;
                if step.is_ok() {
                    second.commit().await.unwrap();
                } else {
                    second.rollback().await.unwrap();
                }
                step
            }
        )
    })
    .await;
    let (lost, target, error) = match (a, b) {
        (Err(error), Ok(Delivery::Handled)) => (ids[0], to_s2, error),
        (Ok(Delivery::Handled), Err(error)) => (ids[1], to_s1, error),
        both => panic!("one of the two loses: {both:?}"),
    };
    let after_the_deadlock = notes(&pool).await.len();
    let mut tx = pool.begin().await.unwrap();
    let again = deliver(&mut tx, &saga, lost, &target).await.unwrap();
    tx.commit().await.unwrap();

    assert!(
        matches!(&error, Error::Database(error) if is_a_deadlock(error)),
        "{error:?}"
    );
    assert_eq!(after_the_deadlock, 2);
    assert_eq!(again, Delivery::Handled);
    assert_eq!(notes(&pool).await.len(), 3);
}
