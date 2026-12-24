use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::deadline::{
    Backoff, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig, schedule,
};
use outlast::events::{Expected, NewEvent, Position, Recorded, Stream, append, read_all};
use outlast::inbox::{Receipt, receive};
use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport, publish};
use outlast::projection::{self, Projection, status};
use outlast::relay::{self, Relay, Undelivered};
use outlast::saga::{Delivery, Error, Saga, Step, deliver};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::{PgConnection, PgPool};
use tokio::sync::{Notify, oneshot};
use uuid::Uuid;

const LEVELS: [&str; 2] = ["repeatable read", "serializable"];
const EFFECT: &str =
    "CREATE TABLE effect (n bigint GENERATED ALWAYS AS IDENTITY, note text NOT NULL)";

async fn database(level: &str) -> Postgres {
    Postgres::start_with(
        outlast::migrations().iter().map(|m| m.sql).chain([EFFECT]),
        &[("default_transaction_isolation", level)],
    )
    .await
}

fn is_a_serialization_failure(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .is_some_and(|code| code == "40001")
}

fn unless_it_failed_to_serialize<T>(read: Result<T, sqlx::Error>) -> Option<T> {
    match read {
        Err(error) if is_a_serialization_failure(&error) => None,
        read => Some(read.unwrap()),
    }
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

async fn record(conn: &mut PgConnection, note: &str) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO effect (note) VALUES ($1)")
        .bind(note)
        .execute(conn)
        .await
        .map(|_| ())
}

async fn effects(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT note FROM effect ORDER BY n")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_that_waited_for_the_first_fails_to_serialize_and_is_a_repeat_when_it_is_tried_again()
 {
    for level in LEVELS {
        let db = database(level).await;
        let pool = db.pool().await;
        let id = Uuid::new_v4();
        let mut first = pool.begin().await.unwrap();
        let received = receive(&mut *first, "billing", id).await.unwrap();
        let repeat = tokio::spawn({
            let pool = pool.clone();
            async move {
                let mut tx = pool.begin().await.unwrap();
                receive(&mut *tx, "billing", id).await
            }
        });
        someone_waits_for_a_lock(&pool).await;

        first.commit().await.unwrap();
        let lost = within("the repeat to end", repeat).await.unwrap();
        let again = receive(&pool, "billing", id).await.unwrap();

        assert_eq!(received, Receipt::First);
        assert!(
            is_a_serialization_failure(lost.as_ref().unwrap_err()),
            "{level}: {lost:?}"
        );
        assert_eq!(again, Receipt::AlreadyProcessed);
    }
}

struct Counter;

impl Saga for Counter {
    const KIND: &'static str = "counter";
    type State = u64;
    type Message = String;
    type Effect = String;

    fn id(&self, _: &String) -> String {
        "c1".to_owned()
    }

    fn start(&self, message: &String) -> Option<Step<u64, String>> {
        Some(Step::to(1).effect(message.clone()))
    }

    fn handle(&self, state: u64, message: &String) -> Step<u64, String> {
        Step::to(state + 1).effect(message.clone())
    }

    fn timeout(&self, state: u64) -> Step<u64, String> {
        Step::to(state)
    }

    async fn perform(&self, conn: &mut PgConnection, note: String) -> Result<(), BoxError> {
        record(conn, &note).await?;
        Ok(())
    }
}

async fn step(pool: &PgPool, id: Uuid, note: &str) -> Result<Delivery, Error> {
    let mut tx = pool.begin().await.unwrap();
    let delivery = deliver(&mut tx, &Counter, id, &note.to_owned()).await?;
    tx.commit().await?;
    Ok(delivery)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_that_waited_for_another_fails_to_serialize_and_is_handled_when_it_is_tried_again() {
    for level in LEVELS {
        let db = database(level).await;
        let pool = db.pool().await;
        let mut notes = Vec::new();
        for (winner, loser) in [("starts", "loses the start"), ("steps", "loses the step")] {
            let id = Uuid::new_v4();
            let mut first = pool.begin().await.unwrap();
            let won = deliver(&mut first, &Counter, Uuid::new_v4(), &winner.to_owned())
                .await
                .unwrap();
            let second = tokio::spawn({
                let pool = pool.clone();
                async move { step(&pool, id, loser).await }
            });
            someone_waits_for_a_lock(&pool).await;

            first.commit().await.unwrap();
            let lost = within("the second step to end", second).await.unwrap();
            let again = step(&pool, id, loser).await.unwrap();

            assert!(
                matches!(&lost, Err(Error::Database(error)) if is_a_serialization_failure(error)),
                "{level}: {lost:?}"
            );
            assert!(matches!(won, Delivery::Started | Delivery::Handled));
            assert_eq!(again, Delivery::Handled);
            notes.extend([winner, loser]);
        }

        let count: i64 = sqlx::query_scalar("SELECT (state #>> '{}')::bigint FROM outlast_saga")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 4);
        assert_eq!(effects(&pool).await, notes);
    }
}

#[derive(Clone, Default)]
struct Wire(Arc<Mutex<Vec<(String, i64)>>>);

impl Transport for Wire {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let n = message.payload()?;
        self.0.lock().unwrap().push((message.key.clone(), n));
        Ok(())
    }
}

impl DeadlineHandler for Wire {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let note: String = deadline.payload()?;
        record(conn, &note).await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_dispatchers_send_every_message_in_the_order_of_its_key() {
    for level in LEVELS {
        let db = database(level).await;
        let pool = db.pool().await;
        for n in 0..12_i64 {
            for key in 0..8 {
                publish(&pool, &format!("k{key}"), "note", &n)
                    .await
                    .unwrap();
            }
        }
        let wire = Wire::default();
        let mut stops = Vec::new();
        let mut running = Vec::new();
        for _ in 0..3 {
            let mut config = DispatcherConfig::default();
            config.poll_interval = Duration::from_millis(20);
            config.lease = Duration::from_secs(600);
            config.concurrency = 4;
            let dispatcher = Dispatcher::new(db.pool().await, wire.clone(), config);
            let (stop, stopped) = oneshot::channel::<()>();
            stops.push(stop);
            running.push(tokio::spawn(async move {
                dispatcher.run(async { drop(stopped.await) }).await;
            }));
        }

        eventually("the outbox to be empty", || async {
            let waiting = unless_it_failed_to_serialize(outbox::waiting(&pool).await)?;
            (waiting.messages == 0).then_some(())
        })
        .await;
        drop(stops);
        for dispatcher in running {
            within("a dispatcher to stop", dispatcher).await.unwrap();
        }

        let sent = wire.0.lock().unwrap().clone();
        for key in 0..8 {
            let of_the_key: Vec<i64> = sent
                .iter()
                .filter(|(k, _)| *k == format!("k{key}"))
                .map(|(_, n)| *n)
                .collect();
            assert_eq!(of_the_key, (0..12).collect::<Vec<_>>(), "{level}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_deadline_workers_commit_every_deadline_once() {
    for level in LEVELS {
        let db = database(level).await;
        let pool = db.pool().await;
        let mut notes: Vec<String> = (0..40).map(|n| format!("{n:02}")).collect();
        for note in &notes {
            schedule(&pool, "note", note, Duration::ZERO).await.unwrap();
        }
        let mut stops = Vec::new();
        let mut running = Vec::new();
        for _ in 0..3 {
            let mut config = WorkerConfig::default();
            config.poll_interval = Duration::from_millis(20);
            config.lease = Duration::from_secs(2);
            config.max_attempts = u32::MAX;
            config.backoff = Backoff::new(Duration::from_millis(10), Duration::from_millis(10));
            config.concurrency = 4;
            let worker = DeadlineWorker::new(db.pool().await, Wire::default(), config);
            let (stop, stopped) = oneshot::channel::<()>();
            stops.push(stop);
            running.push(tokio::spawn(async move {
                worker.run(async { drop(stopped.await) }).await;
            }));
        }

        eventually("every deadline to end", || async {
            let left: i64 = unless_it_failed_to_serialize(
                sqlx::query_scalar("SELECT count(*) FROM outlast_deadline")
                    .fetch_one(&pool)
                    .await,
            )?;
            (left == 0).then_some(())
        })
        .await;
        drop(stops);
        for worker in running {
            within("a worker to stop", worker).await.unwrap();
        }

        let mut ran = effects(&pool).await;
        ran.sort();
        notes.sort();
        assert_eq!(ran, notes, "{level}");
    }
}

async fn append_notes(pool: &PgPool, notes: &[String]) {
    for note in notes {
        let mut tx = pool.begin().await.unwrap();
        append(
            &mut tx,
            &Stream::new("note", "n1"),
            Expected::Any,
            &[NewEvent::new("noted", note).unwrap()],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    eventually("the events to show to a reader", || async {
        let read = unless_it_failed_to_serialize(read_all(pool, Position::START, 100).await)?;
        (read.len() == notes.len()).then_some(())
    })
    .await;
}

fn text(event: &Recorded) -> String {
    event.payload.as_str().unwrap().to_owned()
}

#[derive(Clone, Default)]
struct Notes {
    delivered: Arc<Mutex<Vec<String>>>,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
}

impl Notes {
    fn slow() -> Notes {
        Notes {
            release: Some(Arc::default()),
            ..Notes::default()
        }
    }

    async fn wait(&self) {
        self.entered.notify_one();
        if let Some(release) = &self.release {
            release.notified().await;
        }
    }
}

impl Projection for Notes {
    async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
        record(conn, &text(event)).await?;
        self.wait().await;
        Ok(())
    }
}

impl Relay for Notes {
    async fn deliver(&self, events: &[Recorded]) -> Result<(), Undelivered> {
        self.delivered
            .lock()
            .unwrap()
            .extend(events.iter().map(text));
        self.wait().await;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_projections_and_relays_take_every_event_in_order() {
    for level in LEVELS {
        let db = database(level).await;
        let pool = db.pool().await;
        let notes: Vec<String> = (0..40).map(|n| format!("{n:02}")).collect();
        append_notes(&pool, &notes).await;
        let relayed = Notes::default();
        let mut stops = Vec::new();
        let mut running = Vec::new();
        for _ in 0..3 {
            let mut config = projection::RunnerConfig::default();
            config.poll_interval = Duration::from_millis(20);
            config.batch = 7;
            let runner =
                projection::Runner::new(db.pool().await, "notes", Notes::default(), config);
            let (stop, stopped) = oneshot::channel::<()>();
            stops.push(stop);
            running.push(tokio::spawn(async move {
                runner.run(async { drop(stopped.await) }).await;
            }));
            let mut config = relay::RunnerConfig::default();
            config.poll_interval = Duration::from_millis(20);
            config.batch = 7;
            let runner = relay::Runner::new(db.pool().await, "relayed", relayed.clone(), config);
            let (stop, stopped) = oneshot::channel::<()>();
            stops.push(stop);
            running.push(tokio::spawn(async move {
                runner.run(async { drop(stopped.await) }).await;
            }));
        }

        for name in ["notes", "relayed"] {
            eventually("every event to be taken", || async {
                let status = unless_it_failed_to_serialize(status(&pool, name).await)??;
                (status.applied == 40).then_some(())
            })
            .await;
        }
        drop(stops);
        for runner in running {
            within("a runner to stop", runner).await.unwrap();
        }

        assert_eq!(effects(&pool).await, notes, "{level}");
        assert_eq!(*relayed.delivered.lock().unwrap(), notes, "{level}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_runner_that_was_taken_over_is_rejected_and_the_event_is_applied_once() {
    for level in LEVELS {
        let db = database(level).await;
        let pool = db.pool().await;
        append_notes(&pool, &["a".to_owned()]).await;
        let (slow, slow_relay) = (Notes::slow(), Notes::slow());
        let late_projection = tokio::spawn({
            let runner = projection::Runner::new(
                pool.clone(),
                "notes",
                slow.clone(),
                projection::RunnerConfig::default(),
            );
            async move { runner.run_once().await }
        });
        let late_relay = tokio::spawn({
            let runner = relay::Runner::new(
                pool.clone(),
                "relayed",
                slow_relay.clone(),
                relay::RunnerConfig::default(),
            );
            async move { runner.run_once().await }
        });
        within("the projection to start", slow.entered.notified()).await;
        within("the relay to start", slow_relay.entered.notified()).await;
        sqlx::query("UPDATE outlast_projection SET lease_until = now() - interval '1 minute'")
            .execute(&pool)
            .await
            .unwrap();

        let taken_projection = projection::Runner::new(
            pool.clone(),
            "notes",
            Notes::default(),
            projection::RunnerConfig::default(),
        )
        .run_once()
        .await;
        let taken_relay = relay::Runner::new(
            pool.clone(),
            "relayed",
            Notes::default(),
            relay::RunnerConfig::default(),
        )
        .run_once()
        .await;
        slow.release.as_ref().unwrap().notify_one();
        slow_relay.release.as_ref().unwrap().notify_one();
        let late_projection = within("the late projection", late_projection)
            .await
            .unwrap();
        let late_relay = within("the late relay", late_relay).await.unwrap();

        for taken in [taken_projection, taken_relay] {
            assert!(
                matches!(
                    taken,
                    Ok(Some(projection::Outcome::Applied { events: 1, .. }))
                ),
                "{level}: {taken:?}"
            );
        }
        assert!(
            matches!(
                late_projection,
                Ok(Some(projection::Outcome::Stopped { .. }))
            ),
            "{level}: {late_projection:?}"
        );
        assert!(
            matches!(late_relay, Ok(Some(projection::Outcome::Fenced))),
            "{level}: {late_relay:?}"
        );
        assert_eq!(effects(&pool).await, ["a"], "{level}");
        for name in ["notes", "relayed"] {
            let status = status(&pool, name).await.unwrap().unwrap();
            assert_eq!((status.applied, status.failures), (1, 0), "{level} {name}");
        }
    }
}
