use std::time::{Duration, Instant};

use outlast::deadline::{self, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig};
use outlast::events::{self, Expected, NewEvent, Recorded, Stream};
use outlast::inbox;
use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use outlast::projection::{self, Projection};
use outlast::relay::{self, Relay, Undelivered};
use outlast::saga::{Delivery, Saga, Step, deliver, deliver_owned, forget_ended};
use outlast_testkit::{Postgres, within};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

struct Nothing;

impl Transport for Nothing {
    fn kinds(&self) -> Vec<String> {
        vec!["charged".to_owned()]
    }

    async fn send(&self, _: &Message) -> Result<(), BoxError> {
        Ok(())
    }
}

impl DeadlineHandler for Nothing {
    fn kinds(&self) -> Vec<String> {
        vec!["expire".to_owned()]
    }

    async fn handle(&self, _: &mut PgConnection, _: &Deadline) -> Result<(), BoxError> {
        Ok(())
    }
}

impl Projection for Nothing {
    async fn apply(&self, _: &mut PgConnection, _: &Recorded) -> Result<(), BoxError> {
        Ok(())
    }
}

impl Relay for Nothing {
    async fn deliver(&self, _: &[Recorded]) -> Result<(), Undelivered> {
        Ok(())
    }
}

async fn counting() -> (Postgres, PgPool) {
    let db = Postgres::start_with(
        outlast::migrations().into_iter().map(|m| m.sql),
        &[
            ("shared_preload_libraries", "pg_stat_statements"),
            ("pg_stat_statements.track", "all"),
        ],
    )
    .await;
    let pool = db.pool().await;
    sqlx::raw_sql("CREATE EXTENSION pg_stat_statements")
        .execute(&pool)
        .await
        .unwrap();
    (db, pool)
}

async fn sent(pool: &PgPool) -> Vec<(String, i64)> {
    sqlx::query_as(
        "SELECT query, calls FROM pg_stat_statements \
         WHERE query NOT LIKE '%pg_stat_statements%' ORDER BY query COLLATE \"C\"",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn forget_sent(pool: &PgPool) {
    sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(pool)
        .await
        .unwrap();
}

async fn sent_by<T>(pool: &PgPool, call: impl Future<Output = T>) -> (T, i64) {
    forget_sent(pool).await;
    let answer = call.await;
    let statements = sent(pool).await.iter().map(|(_, calls)| calls).sum();
    (answer, statements)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_call_of_the_outbox_the_inbox_and_deadlines_sends_one_statement() {
    let (_db, pool) = counting().await;
    let mut tx = pool.begin().await.unwrap();

    let (message, publish) = sent_by(&pool, outbox::publish(&mut *tx, "w1", "charged", &1)).await;
    let (cancelled, cancel) = sent_by(&pool, outbox::cancel(&mut *tx, message.unwrap())).await;
    assert!(cancelled.unwrap());
    assert_eq!((publish, cancel), (1, 1));

    let id = Uuid::new_v4();
    let (_, first) = sent_by(&pool, inbox::receive(&mut *tx, "ledger", id)).await;
    let (_, repeat) = sent_by(&pool, inbox::receive(&mut *tx, "ledger", id)).await;
    let (_, forget) = sent_by(
        &pool,
        inbox::forget(&mut *tx, "ledger", Duration::from_secs(60), 10),
    )
    .await;
    assert_eq!((first, repeat, forget), (1, 1, 1));

    let (due, schedule) = sent_by(
        &pool,
        deadline::schedule(&mut *tx, "expire", &1, Duration::from_secs(60)),
    )
    .await;
    let due = due.unwrap();
    let (_, run_again) = sent_by(&pool, deadline::run_again(&mut *tx, due)).await;
    let (cancelled, cancel) = sent_by(&pool, deadline::cancel(&mut *tx, due)).await;
    assert!(cancelled.unwrap());
    assert_eq!((schedule, run_again, cancel), (1, 1, 1));

    let (_, remove) = sent_by(&pool, projection::remove(&mut *tx, "pages")).await;
    assert_eq!(remove, 1);
    tx.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_server_receives_one_statement_for_an_append_of_one_event_and_three_for_several() {
    let (_db, pool) = counting().await;
    let stream = Stream::new("book", "dune");
    let page = |n: i32| NewEvent::new("read", &n).unwrap();
    let mut tx = pool.begin().await.unwrap();

    let (one, for_one) = sent_by(
        &pool,
        events::append(&mut tx, &stream, Expected::NoStream, &[page(1)]),
    )
    .await;
    let (several, for_several) = sent_by(
        &pool,
        events::append(&mut tx, &stream, Expected::Version(1), &[page(2), page(3)]),
    )
    .await;
    one.unwrap();
    several.unwrap();
    assert_eq!((for_one, for_several), (1, 3));
    tx.commit().await.unwrap();
}

#[derive(Serialize, Deserialize)]
struct Open;

enum Signal {
    Start,
    Command,
    Pair,
    Remind,
    Rest,
    End,
}

struct Trip;

impl Saga for Trip {
    const KIND: &'static str = "trip";
    type State = Open;
    type Message = Signal;
    type Effect = ();

    fn id(&self, _: &Signal) -> String {
        "lisbon".to_owned()
    }

    fn start(&self, message: &Signal) -> Option<Step<Open, ()>> {
        matches!(message, Signal::Start).then(|| Step::to(Open))
    }

    fn handle(&self, state: Open, message: &Signal) -> Step<Open, ()> {
        match message {
            Signal::Start => Step::to(state),
            Signal::Command => Step::to(state).send("reserve", &1),
            Signal::Pair => Step::to(state).send("first", &2).send("last", &3),
            Signal::Remind => Step::to(state).deadline(Duration::from_secs(60)),
            Signal::Rest => Step::to(state).clear_deadline(),
            Signal::End => Step::end(state),
        }
    }

    fn timeout(&self, state: Open) -> Step<Open, ()> {
        Step::to(state)
    }

    async fn perform(&self, _: &mut PgConnection, (): ()) -> Result<(), BoxError> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_of_a_saga_uses_a_savepoint_and_forget_ended_is_one_statement() {
    let (_db, pool) = counting().await;
    let mut tx = pool.begin().await.unwrap();
    let repeated = Uuid::new_v4();
    let steps = [
        (Uuid::new_v4(), Signal::Rest, Delivery::NotStarted, 2),
        (repeated, Signal::Start, Delivery::Started, 3),
        (repeated, Signal::Start, Delivery::Duplicate, 1),
        (Uuid::new_v4(), Signal::Start, Delivery::Handled, 2),
        (Uuid::new_v4(), Signal::Command, Delivery::Handled, 2),
        (Uuid::new_v4(), Signal::Pair, Delivery::Handled, 3),
        (Uuid::new_v4(), Signal::Remind, Delivery::Handled, 3),
        (Uuid::new_v4(), Signal::Remind, Delivery::Handled, 4),
        (Uuid::new_v4(), Signal::Rest, Delivery::Handled, 3),
        (Uuid::new_v4(), Signal::End, Delivery::Handled, 2),
        (Uuid::new_v4(), Signal::Rest, Delivery::Ended, 1),
    ];
    for (at, (id, signal, answer, statements)) in steps.into_iter().enumerate() {
        let (delivered, sent) = sent_by(&pool, deliver(&mut tx, &Trip, id, &signal)).await;
        assert_eq!(
            (delivered.unwrap(), sent),
            (answer, statements + 2),
            "step {at}"
        );
    }
    let (result, sent) = sent_by(&pool, deliver_owned(tx, &Trip, repeated, &Signal::Start)).await;
    let (mut tx, delivery) = result.unwrap();
    assert_eq!((delivery, sent), (Delivery::Duplicate, 1));
    let commands: Vec<(String, i32)> = sqlx::query_as(
        "SELECT kind, payload::int FROM outlast_outbox WHERE key = 'lisbon' ORDER BY id",
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert_eq!(
        commands,
        [
            ("reserve".to_owned(), 1),
            ("first".to_owned(), 2),
            ("last".to_owned(), 3)
        ]
    );
    let (_, forget) = sent_by(
        &pool,
        forget_ended::<Trip>(&mut tx, Duration::from_secs(60), 10),
    )
    .await;
    assert_eq!(forget, 1);
    tx.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_saga_command_waits_for_a_publisher_before_taking_its_position() {
    let (_db, pool) = counting().await;
    let mut publisher = pool.begin().await.unwrap();
    outbox::publish(&mut *publisher, "lisbon", "one", &1)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        deliver(&mut tx, &Trip, Uuid::new_v4(), &Signal::Start)
            .await
            .unwrap(),
        Delivery::Started
    );
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let worker = tokio::spawn(async move {
        let result = deliver(&mut tx, &Trip, Uuid::new_v4(), &Signal::Command)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        result
    });
    outlast_testkit::eventually("the command waits for the publisher", || async {
        sqlx::query_scalar::<_, i32>(
            "SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory' AND NOT granted",
        )
        .bind(pid)
        .fetch_optional(&pool)
        .await
        .unwrap()
    })
    .await;
    outbox::publish(&mut *publisher, "lisbon", "two", &2)
        .await
        .unwrap();
    publisher.commit().await.unwrap();
    assert_eq!(
        within("the step commits", worker).await.unwrap(),
        Delivery::Handled
    );
    let kinds: Vec<String> =
        sqlx::query_scalar("SELECT kind FROM outlast_outbox WHERE key = 'lisbon' ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(kinds, ["one", "two", "reserve"]);
}

async fn idles_on<F: Future<Output = ()>>(
    pool: &PgPool,
    poll_interval: Duration,
    statements: &[&str],
    run: impl FnOnce(tokio::sync::oneshot::Receiver<()>) -> F,
) {
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let mut running = std::pin::pin!(run(stopped));
    tokio::select! {
        () = &mut running => panic!("the worker ended"),
        () = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    forget_sent(pool).await;
    let started = Instant::now();
    tokio::select! {
        () = &mut running => panic!("the worker ended"),
        () = tokio::time::sleep(Duration::from_secs(3)) => {}
    }
    let sent = sent(pool).await;
    let polls = started.elapsed().as_millis() / poll_interval.as_millis() + 1;
    stop.send(()).unwrap();
    within("the worker stops", running).await;

    assert_eq!(sent.len(), statements.len(), "{sent:?}");
    for ((query, calls), begins) in sent.iter().zip(statements) {
        assert!(query.starts_with(begins), "{query}");
        assert!(
            (2..=polls).contains(&u128::try_from(*calls).unwrap()),
            "{calls} in {polls} polls: {query}"
        );
    }
}

const RUNNER: [&str; 2] = ["SELECT position", "UPDATE outlast_projection"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_with_nothing_to_do_sends_one_or_two_statements_at_each_poll() {
    let (db, pool) = counting().await;
    let own = db.pool().await;

    let config = DispatcherConfig::default();
    idles_on(
        &pool,
        config.poll_interval,
        &["SELECT id FROM outlast_outbox"],
        |stopped| {
            let dispatcher = Dispatcher::new(own.clone(), Nothing, config);
            async move { dispatcher.run(async { drop(stopped.await) }).await }
        },
    )
    .await;

    let config = WorkerConfig::default();
    idles_on(&pool, config.poll_interval, &["WITH taken AS"], |stopped| {
        let worker = DeadlineWorker::new(own.clone(), Nothing, config);
        async move { worker.run(async { drop(stopped.await) }).await }
    })
    .await;

    let config = projection::RunnerConfig::default();
    idles_on(&pool, config.poll_interval, &RUNNER, |stopped| {
        let runner = projection::Runner::new(own.clone(), "pages", Nothing, config);
        async move { runner.run(async { drop(stopped.await) }).await }
    })
    .await;

    let config = relay::RunnerConfig::default();
    idles_on(&pool, config.poll_interval, &RUNNER, |stopped| {
        let runner = relay::Runner::new(own.clone(), "broker", Nothing, config);
        async move { runner.run(async { drop(stopped.await) }).await }
    })
    .await;
}

#[tokio::test]
async fn enabling_extensions_adds_no_statement_to_a_short_send() {
    let (_db, pool) = counting().await;
    let mut counts = Vec::new();
    for cap in [None, Some(Duration::from_secs(600))] {
        let mut options = DispatcherConfig::default();
        options.extend_up_to = cap;
        let dispatcher = Dispatcher::new(pool.clone(), Nothing, options);
        outbox::publish(&pool, "w1", "charged", &1).await.unwrap();
        sqlx::query("UPDATE outlast_outbox SET available_at = now() - interval '1 minute'")
            .execute(&pool)
            .await
            .unwrap();
        let (result, count) = sent_by(&pool, dispatcher.run_once()).await;
        assert!(matches!(
            result.unwrap(),
            Some(outbox::Outcome::Delivered(_))
        ));
        counts.push(count);
    }
    assert_eq!(counts[0], counts[1]);
}

#[tokio::test]
async fn a_dispatcher_skips_the_tail_of_a_blocked_key_among_up_to_32_keys() {
    let (_db, pool) = counting().await;
    let dispatcher = Dispatcher::new(pool.clone(), Nothing, DispatcherConfig::default());
    outbox::publish(&pool, "busy", "unknown", &0).await.unwrap();
    sqlx::query(
        "INSERT INTO outlast_outbox (message_id, key, kind, payload, available_at) \
         SELECT gen_random_uuid(), 'busy', 'charged', '{}', now() - interval '1 hour' \
         FROM generate_series(1, 20000)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE outlast_outbox")
        .execute(&pool)
        .await
        .unwrap();
    forget_sent(&pool).await;
    assert_eq!(dispatcher.run_once().await.unwrap(), None);
    check_claim_cost(&pool, 1).await;

    for keys in 2..=34 {
        if keys > 2 {
            outbox::publish(&pool, &format!("k{keys}"), "unknown", &0)
                .await
                .unwrap();
        }
        let other = outbox::publish(&pool, "other", "charged", &1)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE outlast_outbox SET available_at = now() - interval '1 hour' WHERE message_id = $1",
        )
        .bind(other)
        .execute(&pool)
        .await
        .unwrap();
        forget_sent(&pool).await;
        assert_eq!(
            dispatcher.run_once().await.unwrap(),
            Some(outbox::Outcome::Delivered(other)),
            "{keys} keys"
        );
        if keys <= 32 {
            check_claim_cost(&pool, keys).await;
        }
    }
}

async fn check_claim_cost(pool: &PgPool, keys: usize) {
    let blocks: i64 = sqlx::query_scalar(
        "SELECT shared_blks_hit + shared_blks_read FROM pg_stat_statements \
         WHERE query LIKE 'UPDATE outlast_outbox%lease_token%'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(
        blocks < 1000,
        "the claim accessed {blocks} blocks for {keys} keys"
    );
}
