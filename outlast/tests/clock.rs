use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::deadline::{self, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig, schedule};
use outlast::events::{Expected, NewEvent, Position, Recorded, Stream, append, read_all};
use outlast::outbox::{
    self, BoxError, Dispatcher, DispatcherConfig, Message, Transport, publish, waiting,
};
use outlast::projection::{self, Projection, Runner, RunnerConfig};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::{PgConnection, PgPool};
use tokio::sync::Notify;

const CLOCK: &str = "CREATE TABLE moved (by interval NOT NULL); \
    INSERT INTO moved VALUES ('0'); \
    CREATE SCHEMA clock; \
    CREATE FUNCTION clock.now() RETURNS timestamptz LANGUAGE sql STABLE \
        AS 'SELECT pg_catalog.now() + by FROM public.moved'; \
    CREATE TABLE effect (note text NOT NULL)";

const LEASE: Duration = Duration::from_secs(3600);

async fn database() -> Postgres {
    Postgres::start_with(
        [CLOCK]
            .into_iter()
            .chain(outlast::migrations().iter().map(|m| m.sql)),
        &[("search_path", "public,clock,pg_catalog")],
    )
    .await
}

async fn set_clock(pool: &PgPool, hours: i32) {
    sqlx::query("UPDATE moved SET by = make_interval(hours => $1)")
        .bind(hours)
        .execute(pool)
        .await
        .unwrap();
}

async fn effects(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT note FROM effect ORDER BY note")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[derive(Clone)]
struct Work {
    name: &'static str,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
    sent: Arc<Mutex<Vec<String>>>,
}

impl Work {
    fn new(name: &'static str) -> Work {
        Work {
            name,
            entered: Arc::default(),
            release: None,
            sent: Arc::default(),
        }
    }

    fn slow(name: &'static str) -> Work {
        Work {
            release: Some(Arc::default()),
            ..Work::new(name)
        }
    }

    async fn wait(&self) {
        self.entered.notify_one();
        if let Some(release) = &self.release {
            release.notified().await;
        }
    }

    async fn write(&self, conn: &mut PgConnection) -> Result<(), BoxError> {
        self.wait().await;
        sqlx::query("INSERT INTO effect (note) VALUES ($1)")
            .bind(self.name)
            .execute(conn)
            .await?;
        Ok(())
    }

    fn release(&self) {
        self.release.as_ref().unwrap().notify_one();
    }

    fn worker(&self, pool: &PgPool) -> DeadlineWorker<Work> {
        let mut config = WorkerConfig::default();
        config.lease = LEASE;
        DeadlineWorker::new(pool.clone(), self.clone(), config)
    }

    fn dispatcher(&self, pool: &PgPool) -> Dispatcher<Work> {
        let mut config = DispatcherConfig::default();
        config.lease = LEASE;
        Dispatcher::new(pool.clone(), self.clone(), config)
    }

    fn runner(&self, pool: &PgPool) -> Runner<Work> {
        let mut config = RunnerConfig::default();
        config.lease = LEASE;
        Runner::new(pool.clone(), "notes", self.clone(), config)
    }
}

impl DeadlineHandler for Work {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, _: &Deadline) -> Result<(), BoxError> {
        self.write(conn).await
    }
}

impl Projection for Work {
    async fn apply(&self, conn: &mut PgConnection, _: &Recorded) -> Result<(), BoxError> {
        self.write(conn).await
    }
}

impl Transport for Work {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        self.wait().await;
        self.sent.lock().unwrap().push(message.payload()?);
        Ok(())
    }
}

async fn note(pool: &PgPool, text: &str) {
    let mut tx = pool.begin().await.unwrap();
    append(
        &mut tx,
        &Stream::new("note", "n1"),
        Expected::Any,
        &[NewEvent::new("noted", &text).unwrap()],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn readable(pool: &PgPool, events: usize) -> Vec<Recorded> {
    eventually("the events to show to a reader", || async {
        let read = read_all(pool, Position::START, 100).await.unwrap();
        (read.len() == events).then_some(read)
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clock_set_forward_ends_a_lease_early_and_only_the_worker_that_took_the_row_commits() {
    let db = database().await;
    let pool = db.pool().await;
    schedule(&pool, "note", &"a", Duration::ZERO).await.unwrap();
    publish(&pool, "k", "note", &"a").await.unwrap();
    note(&pool, "a").await;
    readable(&pool, 1).await;
    let (deadline, message, event) = (
        Work::slow("first deadline"),
        Work::slow("first message"),
        Work::slow("first event"),
    );
    let first_deadline = tokio::spawn({
        let worker = deadline.worker(&pool);
        async move { worker.run_once().await.unwrap() }
    });
    let first_message = tokio::spawn({
        let dispatcher = message.dispatcher(&pool);
        async move { dispatcher.run_once().await.unwrap() }
    });
    let first_event = tokio::spawn({
        let runner = event.runner(&pool);
        async move { runner.run_once().await.unwrap() }
    });
    for work in [&deadline, &message, &event] {
        within("the first worker to start", work.entered.notified()).await;
    }
    let second = Work::new("second");

    assert_eq!(second.worker(&pool).run_once().await.unwrap(), None);
    assert_eq!(second.dispatcher(&pool).run_once().await.unwrap(), None);
    assert_eq!(second.runner(&pool).run_once().await.unwrap(), None);
    set_clock(&pool, 2).await;
    let ran = second.worker(&pool).run_once().await.unwrap();
    let sent = second.dispatcher(&pool).run_once().await.unwrap();
    let applied = second.runner(&pool).run_once().await.unwrap();
    for work in [&deadline, &message, &event] {
        work.release();
    }
    let late_deadline = within("the first worker", first_deadline).await.unwrap();
    let late_message = within("the first dispatcher", first_message).await.unwrap();
    let late_event = within("the first runner", first_event).await.unwrap();

    assert!(matches!(ran, Some(deadline::Outcome::Completed(_))));
    assert!(matches!(sent, Some(outbox::Outcome::Delivered(_))));
    assert!(matches!(
        applied,
        Some(projection::Outcome::Applied { events: 1, .. })
    ));
    assert!(matches!(late_deadline, Some(deadline::Outcome::Fenced(_))));
    assert!(matches!(late_message, Some(outbox::Outcome::Fenced(_))));
    assert_eq!(late_event, Some(projection::Outcome::Fenced));
    assert_eq!(effects(&pool).await, ["second", "second"]);
    assert_eq!(message.sent.lock().unwrap().len(), 1);
    assert_eq!(second.sent.lock().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clock_set_back_makes_a_lease_and_a_due_time_last_longer_and_nothing_is_lost() {
    let db = database().await;
    let pool = db.pool().await;
    schedule(&pool, "note", &"leased", Duration::ZERO)
        .await
        .unwrap();
    publish(&pool, "k", "note", &"a").await.unwrap();
    note(&pool, "a").await;
    readable(&pool, 1).await;
    let dead = Work::slow("dead");
    let runs = [
        tokio::spawn({
            let worker = dead.worker(&pool);
            async move { drop(worker.run_once().await) }
        }),
        tokio::spawn({
            let dispatcher = dead.dispatcher(&pool);
            async move { drop(dispatcher.run_once().await) }
        }),
        tokio::spawn({
            let runner = dead.runner(&pool);
            async move { drop(runner.run_once().await) }
        }),
    ];
    eventually("every row to be leased", || async {
        let leased: i64 = sqlx::query_scalar(
            "SELECT (SELECT count(*) FROM outlast_deadline WHERE lease_until > now()) \
                  + (SELECT count(*) FROM outlast_outbox WHERE lease_until > now()) \
                  + (SELECT count(*) FROM outlast_projection WHERE lease_until > now())",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        (leased == 3).then_some(())
    })
    .await;
    for run in runs {
        run.abort();
        assert!(run.await.unwrap_err().is_cancelled());
    }
    schedule(&pool, "note", &"due", Duration::ZERO)
        .await
        .unwrap();
    let healthy = Work::new("healthy");
    let (worker, dispatcher, runner) = (
        healthy.worker(&pool),
        healthy.dispatcher(&pool),
        healthy.runner(&pool),
    );

    for hours in [-5, 0] {
        set_clock(&pool, hours).await;
        if hours == 0 {
            assert!(matches!(
                worker.run_once().await.unwrap(),
                Some(deadline::Outcome::Completed(_))
            ));
        }
        assert_eq!(worker.run_once().await.unwrap(), None, "{hours}");
        assert_eq!(dispatcher.run_once().await.unwrap(), None, "{hours}");
        assert_eq!(runner.run_once().await.unwrap(), None, "{hours}");
    }
    set_clock(&pool, 2).await;

    assert!(matches!(
        worker.run_once().await.unwrap(),
        Some(deadline::Outcome::Completed(_))
    ));
    assert!(matches!(
        dispatcher.run_once().await.unwrap(),
        Some(outbox::Outcome::Delivered(_))
    ));
    assert!(matches!(
        runner.run_once().await.unwrap(),
        Some(projection::Outcome::Applied { events: 1, .. })
    ));
    assert_eq!(effects(&pool).await, ["healthy", "healthy", "healthy"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clock_set_back_between_two_writes_changes_neither_the_order_of_a_key_nor_of_the_events()
{
    let db = database().await;
    let pool = db.pool().await;
    publish(&pool, "k", "note", &"first").await.unwrap();
    note(&pool, "first").await;
    set_clock(&pool, -2).await;
    let age = waiting(&pool).await.unwrap().oldest;
    publish(&pool, "k", "note", &"second").await.unwrap();
    note(&pool, "second").await;
    let work = Work::new("reader");
    let dispatcher = work.dispatcher(&pool);

    let while_behind = dispatcher.run_once().await.unwrap();
    set_clock(&pool, 0).await;
    while dispatcher.run_once().await.unwrap().is_some() {}

    assert_eq!(age, Some(Duration::ZERO));
    assert_eq!(while_behind, None);
    assert_eq!(*work.sent.lock().unwrap(), ["first", "second"]);
    let read = readable(&pool, 2).await;
    let texts: Vec<_> = read.iter().map(|e| e.payload.as_str().unwrap()).collect();
    assert_eq!(texts, ["first", "second"]);
    assert!(read[0].recorded_at > read[1].recorded_at);
}
