use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::deadline::{
    self, Backoff, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig, schedule,
};
use outlast::events::{Expected, NewEvent, Position, Recorded, Stream, append, read_all};
use outlast::inbox::{Receipt, receive};
use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport, publish};
use outlast::projection::{Projection, Runner, RunnerConfig, status};
use outlast_testkit::{Replicated, eventually, within};
use sqlx::{PgConnection, PgPool};
use tokio::sync::{oneshot, watch};
use uuid::Uuid;

const EFFECT: &str = "CREATE TABLE effect (part text NOT NULL, note text NOT NULL)";

async fn replicated(synchronous: bool) -> Replicated {
    Replicated::start(
        outlast::migrations().iter().map(|m| m.sql).chain([EFFECT]),
        synchronous,
    )
    .await
}

const HELD: &str = "10";

#[derive(Clone)]
struct Work {
    sent: Arc<Mutex<Vec<String>>>,
    held: Arc<AtomicUsize>,
    go_on: Arc<watch::Sender<bool>>,
}

impl Work {
    fn new() -> Work {
        Work {
            sent: Arc::default(),
            held: Arc::default(),
            go_on: Arc::new(watch::channel(false).0),
        }
    }

    async fn hold(&self, note: &str) {
        if note == HELD {
            self.held.fetch_add(1, Ordering::SeqCst);
            let mut go_on = self.go_on.subscribe();
            go_on.wait_for(|go_on| *go_on).await.unwrap();
        }
    }
}

async fn record(conn: &mut PgConnection, part: &str, note: &str) -> Result<(), BoxError> {
    sqlx::query("INSERT INTO effect (part, note) VALUES ($1, $2)")
        .bind(part)
        .bind(note)
        .execute(conn)
        .await?;
    Ok(())
}

impl Transport for Work {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let note: String = message.payload()?;
        self.sent.lock().unwrap().push(note.clone());
        self.hold(&note).await;
        Ok(())
    }
}

impl DeadlineHandler for Work {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let note: String = deadline.payload()?;
        record(conn, "deadline", &note).await?;
        self.hold(&note).await;
        Ok(())
    }
}

impl Projection for Work {
    async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
        record(conn, "event", note(event)).await?;
        self.hold(note(event)).await;
        Ok(())
    }
}

async fn write(pool: &PgPool, note: &str) -> Result<(), BoxError> {
    let mut tx = pool.begin().await?;
    publish(&mut *tx, "k", "note", &note).await?;
    schedule(&mut *tx, "note", &note, Duration::ZERO).await?;
    append(
        &mut tx,
        &Stream::new("note", "n1"),
        Expected::Any,
        &[NewEvent::new("noted", &note)?],
    )
    .await?;
    record(&mut tx, "business", note).await?;
    tx.commit().await?;
    Ok(())
}

async fn effects(pool: &PgPool, part: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT note FROM effect WHERE part = $1 ORDER BY note")
        .bind(part)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn readable(pool: &PgPool, events: usize) -> Vec<Recorded> {
    eventually("the events to show to a reader", || async {
        let read = read_all(pool, Position::START, 100).await.unwrap();
        (read.len() == events).then_some(read)
    })
    .await
}

fn note(event: &Recorded) -> &str {
    event.payload.as_str().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_workers_go_on_after_a_failover_and_lose_nothing_that_a_synchronous_replica_has() {
    let db = replicated(true).await;
    let pool = db.primary().await;
    let notes: Vec<String> = (0..60).map(|n| format!("{n:02}")).collect();
    for note in &notes {
        write(&pool, note).await.unwrap();
    }
    let work = Work::new();
    let mut pools = Vec::new();
    let mut stops = Vec::new();
    let mut running = Vec::new();
    let mut start = |pool: PgPool| {
        let (stop, stopped) = oneshot::channel::<()>();
        stops.push(stop);
        pools.push(pool);
        async { drop(stopped.await) }
    };
    let mut config = DispatcherConfig::default();
    config.lease = Duration::from_secs(2);
    let dispatcher_pool = db.primary().await;
    let dispatcher = Dispatcher::new(dispatcher_pool.clone(), work.clone(), config);
    let stopped = start(dispatcher_pool);
    running.push(tokio::spawn(async move { dispatcher.run(stopped).await }));
    let mut config = WorkerConfig::default();
    config.lease = Duration::from_secs(2);
    config.backoff = Backoff::new(Duration::from_millis(10), Duration::from_millis(10));
    let worker_pool = db.primary().await;
    let worker = DeadlineWorker::new(worker_pool.clone(), work.clone(), config);
    let stopped = start(worker_pool);
    running.push(tokio::spawn(async move { worker.run(stopped).await }));
    let mut config = RunnerConfig::default();
    config.lease = Duration::from_secs(2);
    config.poll_interval = Duration::from_millis(50);
    let runner_pool = db.primary().await;
    let runner = Runner::new(runner_pool.clone(), "notes", work.clone(), config);
    let stopped = start(runner_pool);
    running.push(tokio::spawn(async move { runner.run(stopped).await }));

    eventually("every worker to be in the middle of its work", || async {
        (work.held.load(Ordering::SeqCst) == 3).then_some(())
    })
    .await;
    db.fail_over().await;
    let promoted = db.replica().await;
    for pool in &pools {
        pool.set_connect_options((*promoted.connect_options()).clone());
    }
    work.go_on.send(true).unwrap();
    eventually("every worker to finish on the promoted replica", || async {
        let waiting = outbox::waiting(&promoted).await.unwrap().messages;
        let due = deadline::overdue(&promoted).await.unwrap();
        let status = status(&promoted, "notes").await.unwrap()?;
        (waiting == 0 && due.oldest.is_none() && status.applied == 60).then_some(())
    })
    .await;
    drop(stops);
    for worker in running {
        within("a worker to stop", worker).await.unwrap();
    }

    assert_eq!(effects(&promoted, "business").await, notes);
    assert_eq!(effects(&promoted, "deadline").await, notes);
    assert_eq!(effects(&promoted, "event").await, notes);
    let sent = work.sent.lock().unwrap().clone();
    let mut first_time = Vec::new();
    let mut seen = BTreeSet::new();
    for note in &sent {
        if seen.insert(note.clone()) {
            first_time.push(note.clone());
        }
    }
    assert_eq!(first_time, notes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failover_to_a_replica_that_was_behind_undoes_whole_transactions_and_repeats_their_work()
{
    let db = replicated(false).await;
    let pool = db.primary().await;
    write(&pool, "kept").await.unwrap();
    let received = Uuid::new_v4();
    let replica = db.replica().await;
    eventually("the replica to have the first write", || async {
        (effects(&replica, "business").await == ["kept"]).then_some(())
    })
    .await;
    replica.close().await;
    db.cut_off().await;
    let work = Work::new();
    let ended = |pool: &PgPool| {
        let dispatcher = Dispatcher::new(pool.clone(), work.clone(), DispatcherConfig::default());
        let worker = DeadlineWorker::new(pool.clone(), work.clone(), WorkerConfig::default());
        async move {
            (
                dispatcher.run_once().await.unwrap(),
                worker.run_once().await.unwrap(),
            )
        }
    };

    let before = ended(&pool).await;
    write(&pool, "lost").await.unwrap();
    let first = receive(&pool, "billing", received).await.unwrap();
    db.fail_over().await;
    let promoted = db.replica().await;
    let business = effects(&promoted, "business").await;
    let after = ended(&promoted).await;
    let again = receive(&promoted, "billing", received).await.unwrap();

    for (sent, ran) in [&before, &after] {
        assert!(matches!(sent, Some(outbox::Outcome::Delivered(_))));
        assert!(matches!(ran, Some(deadline::Outcome::Completed(_))));
    }
    assert_eq!(business, ["kept"]);
    assert_eq!(*work.sent.lock().unwrap(), ["kept", "kept"]);
    assert_eq!(effects(&promoted, "deadline").await, ["kept"]);
    assert_eq!((first, again), (Receipt::First, Receipt::First));
    assert_eq!(ended(&promoted).await, (None, None));
    let events = readable(&promoted, 1).await;
    assert_eq!(note(&events[0]), "kept");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_kept_outside_the_database_can_pass_events_written_after_a_failover_that_lost_some()
 {
    let db = replicated(false).await;
    let pool = db.primary().await;
    write(&pool, "kept").await.unwrap();
    let replica = db.replica().await;
    eventually("the replica to have the first write", || async {
        (effects(&replica, "business").await == ["kept"]).then_some(())
    })
    .await;
    replica.close().await;
    db.cut_off().await;
    for n in 0..100 {
        write(&pool, &format!("lost {n}")).await.unwrap();
    }
    let outside = eventually("the last lost event to show", || async {
        let read = read_all(&pool, Position::START, 200).await.unwrap();
        (read.len() == 101).then(|| read[100].position)
    })
    .await;

    db.fail_over().await;
    let promoted = db.replica().await;
    write(&promoted, "new").await.unwrap();
    let all = readable(&promoted, 2).await;
    let after_outside = read_all(&promoted, outside, 10).await.unwrap();

    assert_eq!([note(&all[0]), note(&all[1])], ["kept", "new"]);
    assert!(after_outside.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_calls_that_only_read_work_on_a_replica_and_the_workers_do_not() {
    let db = replicated(true).await;
    let pool = db.primary().await;
    let mut open = pool.begin().await.unwrap();
    append(
        &mut open,
        &Stream::new("note", "open"),
        Expected::Any,
        &[NewEvent::new("noted", &"open").unwrap()],
    )
    .await
    .unwrap();
    write(&pool, "a").await.unwrap();
    let replica = db.replica().await;
    eventually("the replica to have the write", || async {
        (effects(&replica, "business").await == ["a"]).then_some(())
    })
    .await;
    let while_open = read_all(&replica, Position::START, 10).await.unwrap();
    open.commit().await.unwrap();

    let read = readable(&replica, 2).await;
    let texts: Vec<&str> = read.iter().map(note).collect();
    let messages = outbox::waiting(&replica).await.unwrap().messages;
    let due = deadline::overdue(&replica).await.unwrap();
    let no_projection = status(&replica, "notes").await.unwrap();
    let refused = [
        Dispatcher::new(replica.clone(), Work::new(), DispatcherConfig::default())
            .run_once()
            .await
            .unwrap_err(),
        DeadlineWorker::new(replica.clone(), Work::new(), WorkerConfig::default())
            .run_once()
            .await
            .unwrap_err(),
        Runner::new(
            replica.clone(),
            "notes",
            Work::new(),
            RunnerConfig::default(),
        )
        .run_once()
        .await
        .unwrap_err(),
    ];

    assert!(while_open.is_empty(), "{while_open:?}");
    assert_eq!(texts, ["open", "a"]);
    assert_eq!(messages, 1);
    assert!(due.oldest.is_some());
    assert_eq!(no_projection, None);
    for error in refused {
        let code = error.as_database_error().and_then(|e| e.code());
        assert_eq!(code.as_deref(), Some("25006"), "{error}");
    }
}
