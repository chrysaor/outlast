use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use outlast::BoxError;
use outlast::events::{self, Expected, NewEvent, Position, Recorded, Stream};
use outlast::inbox::{self, Receipt};
use outlast::projection::{Projection, Runner, RunnerConfig};
use outlast::saga::{self, Delivery, Saga, Step};
use serde_json::json;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

#[path = "../shared.rs"]
mod shared;

use shared::{micros, percentile, start, stats};

const WORKERS: usize = 8;
const EACH: usize = 2000;
const STREAMS_OF_EACH: usize = 50;
const BATCH: usize = 10;
const PAGE: u32 = 1000;
const TABLES: &str = "CREATE TABLE ledger (n bigserial PRIMARY KEY, amount bigint NOT NULL); \
     CREATE TABLE plain_event (n bigserial UNIQUE, stream text NOT NULL, version bigint NOT NULL, \
       event_type text NOT NULL, payload jsonb NOT NULL, PRIMARY KEY (stream, version)); \
     CREATE TABLE plain_seen (id uuid PRIMARY KEY); \
     CREATE TABLE plain_saga (id text PRIMARY KEY, state jsonb NOT NULL); \
     CREATE TABLE plain_command (n bigserial PRIMARY KEY, saga text NOT NULL, payload jsonb NOT NULL); \
     CREATE TABLE counted (stream text PRIMARY KEY, events bigint NOT NULL); \
     CREATE TABLE plain_position (name text PRIMARY KEY, n bigint NOT NULL)";

struct Measured {
    ops: usize,
    seconds: f64,
    latencies: Vec<u64>,
    statements: f64,
    commits: f64,
    wal: f64,
}

fn print(part: &str, system: &str, unit: &str, m: &Measured) {
    let mut sorted = m.latencies.clone();
    sorted.sort_unstable();
    let (p50, p95, p99) = if sorted.is_empty() {
        (0.0, 0.0, 0.0)
    } else {
        (
            percentile(&sorted, 0.50),
            percentile(&sorted, 0.95),
            percentile(&sorted, 0.99),
        )
    };
    println!(
        "{:<11} {:<14} {:>9.0} {:<7} {:>8.2} {:>8.2} {:>8.2} {:>8.2} {:>9.2} {:>9.0}",
        part,
        system,
        m.ops as f64 / m.seconds,
        format!("{unit}/s"),
        p50,
        p95,
        p99,
        m.statements,
        m.commits,
        m.wal
    );
}

async fn statements(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT coalesce(sum(calls), 0)::int8 FROM pg_stat_statements \
         WHERE toplevel AND query !~* '^\\s*(begin|commit)' AND query NOT LIKE '%pg_stat%'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn measure<F, Fut>(pool: &PgPool, ops: usize, work: F) -> Measured
where
    F: Fn(usize) -> Fut,
    Fut: Future<Output = Vec<u64>> + Send + 'static,
{
    sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(pool)
        .await
        .unwrap();
    let before = stats(pool).await;
    let before_statements = statements(pool).await;
    let began = Instant::now();
    let tasks: Vec<_> = (0..WORKERS).map(|w| tokio::spawn(work(w))).collect();
    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(task.await.unwrap());
    }
    let seconds = began.elapsed().as_secs_f64();
    let after = stats(pool).await;
    let ran = (statements(pool).await - before_statements) as f64;
    if std::env::var_os("STATEMENTS").is_some() {
        shared::print_statements(pool, "this part", "operation", ops).await;
    }
    Measured {
        ops,
        seconds,
        latencies,
        statements: ran / ops as f64,
        commits: (after[0] - before[0]) as f64 / ops as f64,
        wal: (after[1] - before[1]) as f64 / ops as f64,
    }
}

async fn inbox_run(pool: &PgPool, recorded: bool) -> Measured {
    measure(pool, WORKERS * EACH, |_| {
        let pool = pool.clone();
        async move {
            let mut latencies = Vec::with_capacity(EACH);
            let mut last = Uuid::new_v4();
            for i in 0..EACH {
                let id = if i % 10 == 9 { last } else { Uuid::new_v4() };
                last = id;
                let began = micros();
                let mut tx = pool.begin().await.unwrap();
                let first = !recorded
                    || inbox::receive(&mut *tx, "bench", id).await.unwrap() == Receipt::First;
                if first {
                    sqlx::query("INSERT INTO ledger (amount) VALUES (1)")
                        .execute(&mut *tx)
                        .await
                        .unwrap();
                }
                tx.commit().await.unwrap();
                latencies.push(micros() - began);
            }
            latencies
        }
    })
    .await
}

async fn inbox_hand(pool: &PgPool) -> Measured {
    measure(pool, WORKERS * EACH, |_| {
        let pool = pool.clone();
        async move {
            let mut latencies = Vec::with_capacity(EACH);
            let mut last = Uuid::new_v4();
            for i in 0..EACH {
                let id = if i % 10 == 9 { last } else { Uuid::new_v4() };
                last = id;
                let began = micros();
                let mut tx = pool.begin().await.unwrap();
                sqlx::query(
                    "WITH seen AS (INSERT INTO plain_seen (id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING id) \
                     INSERT INTO ledger (amount) SELECT 1 FROM seen",
                )
                .bind(id)
                .execute(&mut *tx)
                .await
                .unwrap();
                tx.commit().await.unwrap();
                latencies.push(micros() - began);
            }
            latencies
        }
    })
    .await
}

struct Order;

fn order_step(taken: i64) -> Step<i64, i64> {
    Step::to(taken).effect(1).send("take", &taken)
}

impl Saga for Order {
    const KIND: &'static str = "order";
    type State = i64;
    type Message = String;
    type Effect = i64;

    fn id(&self, message: &String) -> String {
        message.clone()
    }

    fn start(&self, _: &String) -> Option<Step<i64, i64>> {
        Some(order_step(0))
    }

    fn handle(&self, taken: i64, _: &String) -> Step<i64, i64> {
        order_step(taken + 1)
    }

    fn timeout(&self, taken: i64) -> Step<i64, i64> {
        Step::to(taken)
    }

    async fn perform(&self, conn: &mut PgConnection, amount: i64) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO ledger (amount) VALUES ($1)")
            .bind(amount)
            .execute(conn)
            .await?;
        Ok(())
    }
}

async fn saga_run(pool: &PgPool, owned: bool) -> Measured {
    for w in 0..WORKERS {
        for s in 0..STREAMS_OF_EACH {
            let mut tx = pool.begin().await.unwrap();
            let started = saga::deliver(&mut tx, &Order, Uuid::new_v4(), &format!("{w}-{s}"))
                .await
                .unwrap();
            assert_eq!(started, Delivery::Started);
            tx.commit().await.unwrap();
        }
    }
    measure(pool, WORKERS * EACH, |w| {
        let pool = pool.clone();
        async move {
            let mut latencies = Vec::with_capacity(EACH);
            for i in 0..EACH {
                let order = format!("{w}-{}", i % STREAMS_OF_EACH);
                let began = micros();
                let mut tx = pool.begin().await.unwrap();
                let id = Uuid::new_v4();
                let (tx, handled) = if owned {
                    saga::deliver_owned(tx, &Order, id, &order).await.unwrap()
                } else {
                    let handled = saga::deliver(&mut tx, &Order, id, &order).await.unwrap();
                    (tx, handled)
                };
                tx.commit().await.unwrap();
                latencies.push(micros() - began);
                assert_eq!(handled, Delivery::Handled);
            }
            latencies
        }
    })
    .await
}

async fn saga_hand(pool: &PgPool) -> Measured {
    sqlx::query(
        "INSERT INTO plain_saga (id, state) \
         SELECT w || '-' || s, '0' FROM generate_series(0, $1) w, generate_series(0, $2) s",
    )
    .bind(i32::try_from(WORKERS).unwrap() - 1)
    .bind(i32::try_from(STREAMS_OF_EACH).unwrap() - 1)
    .execute(pool)
    .await
    .unwrap();
    measure(pool, WORKERS * EACH, |w| {
        let pool = pool.clone();
        async move {
            let mut latencies = Vec::with_capacity(EACH);
            for i in 0..EACH {
                let order = format!("{w}-{}", i % STREAMS_OF_EACH);
                let began = micros();
                let mut tx = pool.begin().await.unwrap();
                let state: serde_json::Value = sqlx::query_scalar(
                    "WITH seen AS (INSERT INTO plain_seen (id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING id) \
                     SELECT state FROM plain_saga WHERE id = $2 AND EXISTS (SELECT 1 FROM seen) FOR UPDATE",
                )
                .bind(Uuid::new_v4())
                .bind(&order)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
                let taken = state.as_i64().unwrap() + 1;
                sqlx::query(
                    "WITH effect AS (INSERT INTO ledger (amount) VALUES (1)), \
                          command AS (INSERT INTO plain_command (saga, payload) VALUES ($1, $2)) \
                     UPDATE plain_saga SET state = $2 WHERE id = $1",
                )
                .bind(&order)
                .bind(json!(taken))
                .execute(&mut *tx)
                .await
                .unwrap();
                tx.commit().await.unwrap();
                latencies.push(micros() - began);
            }
            latencies
        }
    })
    .await
}

fn new_events(count: usize, worker: usize, i: usize) -> Vec<NewEvent> {
    (0..count)
        .map(|k| {
            NewEvent::new(
                "added",
                &json!({"worker": worker, "i": i, "k": k, "sent": micros()}),
            )
            .unwrap()
        })
        .collect()
}

async fn append_run(pool: &PgPool, per_append: usize) -> Measured {
    measure(pool, WORKERS * EACH, move |w| {
        let pool = pool.clone();
        async move {
            let mut versions = vec![0u64; STREAMS_OF_EACH];
            let mut latencies = Vec::with_capacity(EACH);
            for i in 0..EACH {
                let s = i % STREAMS_OF_EACH;
                let stream = Stream::new("account", format!("{per_append}-{w}-{s}"));
                let expected = match versions[s] {
                    0 => Expected::NoStream,
                    v => Expected::Version(v),
                };
                let batch = new_events(per_append, w, i);
                let began = micros();
                let mut tx = pool.begin().await.unwrap();
                events::append(&mut tx, &stream, expected, &batch)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                latencies.push(micros() - began);
                versions[s] += per_append as u64;
            }
            latencies
        }
    })
    .await
}

async fn append_hand(pool: &PgPool, per_append: usize) -> Measured {
    measure(pool, WORKERS * EACH, move |w| {
        let pool = pool.clone();
        async move {
            let mut versions = vec![0i64; STREAMS_OF_EACH];
            let mut latencies = Vec::with_capacity(EACH);
            for i in 0..EACH {
                let s = i % STREAMS_OF_EACH;
                let stream = format!("plain-{per_append}-{w}-{s}");
                let payloads: Vec<serde_json::Value> = new_events(per_append, w, i)
                    .into_iter()
                    .map(|e| e.payload)
                    .collect();
                let began = micros();
                let mut tx = pool.begin().await.unwrap();
                sqlx::query(
                    "INSERT INTO plain_event (stream, version, event_type, payload) \
                     SELECT $1, $2 + o, 'added', p FROM unnest($3::jsonb[]) WITH ORDINALITY AS u(p, o)",
                )
                .bind(&stream)
                .bind(versions[s])
                .bind(&payloads)
                .execute(&mut *tx)
                .await
                .unwrap();
                tx.commit().await.unwrap();
                latencies.push(micros() - began);
                versions[s] += per_append as i64;
            }
            latencies
        }
    })
    .await
}

async fn read_through(pool: &PgPool) -> (usize, f64, Vec<u64>) {
    let began = Instant::now();
    let mut after = Position::START;
    let mut read = 0;
    let mut pages = Vec::new();
    loop {
        let t = micros();
        let page = events::read_all(pool, after, PAGE).await.unwrap();
        pages.push(micros() - t);
        let Some(last) = page.last() else { break };
        after = last.position;
        read += page.len();
    }
    (read, began.elapsed().as_secs_f64(), pages)
}

async fn read_hand(pool: &PgPool) -> (usize, f64, Vec<u64>) {
    let began = Instant::now();
    let mut after = 0i64;
    let mut read = 0;
    let mut pages = Vec::new();
    loop {
        let t = micros();
        let page: Vec<(i64, String, i64, serde_json::Value)> = sqlx::query_as(
            "SELECT n, stream, version, payload FROM plain_event WHERE n > $1 ORDER BY n LIMIT $2",
        )
        .bind(after)
        .bind(i64::from(PAGE))
        .fetch_all(pool)
        .await
        .unwrap();
        pages.push(micros() - t);
        let Some(last) = page.last() else { break };
        after = last.0;
        read += page.len();
    }
    (read, began.elapsed().as_secs_f64(), pages)
}

#[derive(Clone)]
struct Count(Arc<Mutex<Vec<u64>>>);

impl Projection for Count {
    async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
        sqlx::query(
            "INSERT INTO counted (stream, events) VALUES ($1, 1) \
             ON CONFLICT (stream) DO UPDATE SET events = counted.events + 1",
        )
        .bind(&event.stream.id)
        .execute(&mut *conn)
        .await?;
        if let Some(sent) = event.payload["sent"].as_u64() {
            self.0.lock().unwrap().push(micros().saturating_sub(sent));
        }
        Ok(())
    }
}

async fn catch_up(pool: &PgPool, name: &str, together: bool) -> (usize, f64) {
    let runner = Runner::new(pool.clone(), name, Count(Arc::default()), {
        let mut changed = RunnerConfig::default();
        changed.batch = 100;
        changed.together = together;
        changed
    });
    let began = Instant::now();
    let mut applied = 0usize;
    while let Some(outlast::projection::Outcome::Applied { events, .. }) =
        runner.run_once().await.unwrap()
    {
        applied += events as usize;
    }
    (applied, began.elapsed().as_secs_f64())
}

async fn catch_up_hand(pool: &PgPool) -> (usize, f64) {
    sqlx::query("INSERT INTO plain_position VALUES ('hand', 0)")
        .execute(pool)
        .await
        .unwrap();
    let began = Instant::now();
    let mut applied = 0usize;
    loop {
        let mut tx = pool.begin().await.unwrap();
        let at: i64 =
            sqlx::query_scalar("SELECT n FROM plain_position WHERE name = 'hand' FOR UPDATE")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let page: Vec<(i64, String)> =
            sqlx::query_as("SELECT n, stream FROM plain_event WHERE n > $1 ORDER BY n LIMIT 100")
                .bind(at)
                .fetch_all(&mut *tx)
                .await
                .unwrap();
        let Some(last) = page.last().map(|row| row.0) else {
            break;
        };
        for (_, stream) in &page {
            sqlx::query(
                "INSERT INTO counted (stream, events) VALUES ($1, 1) \
                 ON CONFLICT (stream) DO UPDATE SET events = counted.events + 1",
            )
            .bind(stream)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        sqlx::query("UPDATE plain_position SET n = $1 WHERE name = 'hand'")
            .bind(last)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        applied += page.len();
    }
    (applied, began.elapsed().as_secs_f64())
}

async fn live(pool: &PgPool, poll: Duration) -> Vec<u64> {
    let seen = Count(Arc::default());
    let name = format!("live-{}", poll.as_millis());
    let runner = Runner::new(pool.clone(), name.as_str(), seen.clone(), {
        let mut changed = RunnerConfig::default();
        changed.poll_interval = poll;
        changed
    });
    while let Some(outlast::projection::Outcome::Applied { .. }) = runner.run_once().await.unwrap()
    {
    }
    seen.0.lock().unwrap().clear();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        runner
            .run(async {
                stopped.await.ok();
            })
            .await
    });
    let stream = Stream::new("live", name);
    for i in 0..300u64 {
        let mut tx = pool.begin().await.unwrap();
        let expected = if i == 0 {
            Expected::NoStream
        } else {
            Expected::Version(i)
        };
        events::append(&mut tx, &stream, expected, &new_events(1, 0, i as usize))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    while seen.0.lock().unwrap().len() < 300 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.send(()).unwrap();
    running.await.unwrap();
    seen.0.lock().unwrap().clone()
}

fn print_read(part: &str, system: &str, unit: &str, events: usize, seconds: f64, lat: Vec<u64>) {
    print(
        part,
        system,
        unit,
        &Measured {
            ops: events,
            seconds,
            latencies: lat,
            statements: f64::NAN,
            commits: f64::NAN,
            wal: f64::NAN,
        },
    );
}

#[tokio::main]
async fn main() {
    println!(
        "{} workers x {} operations each; latency in ms per operation; statements, commits and WAL bytes per operation",
        WORKERS, EACH
    );
    println!(
        "{:<11} {:<14} {:>9} {:<7} {:>8} {:>8} {:>8} {:>8} {:>9} {:>9}",
        "part", "system", "rate", "", "p50", "p95", "p99", "stmts", "commits", "wal B"
    );

    let db = start(outlast::migrations().iter().map(|m| m.sql), true).await;
    let pool = db.pool().await;
    sqlx::raw_sql(TABLES).execute(&pool).await.unwrap();

    let chosen = std::env::var("PARTS").ok();
    let runs = |part: &str| {
        chosen
            .as_deref()
            .is_none_or(|c| c.split(',').any(|name| name == part))
    };
    if runs("inbox") {
        print("inbox", "none", "msg", &inbox_run(&pool, false).await);
        print("inbox", "outlast", "msg", &inbox_run(&pool, true).await);
        print("inbox", "hand-sql", "msg", &inbox_hand(&pool).await);
    }
    if runs("saga") {
        let owned = std::env::var_os("SAGA_OWNED").is_some();
        let system = if owned { "outlast-owned" } else { "outlast" };
        print("saga", system, "step", &saga_run(&pool, owned).await);
        print("saga", "hand-sql", "step", &saga_hand(&pool).await);
    }
    if !runs("events") {
        return;
    }

    print("append-1", "outlast", "append", &append_run(&pool, 1).await);
    print(
        "append-1",
        "hand-sql",
        "append",
        &append_hand(&pool, 1).await,
    );
    print(
        "append-10",
        "outlast",
        "append",
        &append_run(&pool, BATCH).await,
    );
    print(
        "append-10",
        "hand-sql",
        "append",
        &append_hand(&pool, BATCH).await,
    );

    let (n, s, pages) = read_through(&pool).await;
    print_read("read_all", "outlast", "event", n, s, pages);
    let (n, s, pages) = read_hand(&pool).await;
    print_read("read_all", "hand-sql", "event", n, s, pages);

    let (n, s) = catch_up(&pool, "each", false).await;
    print_read("catch-up", "outlast-each", "event", n, s, Vec::new());
    let (n, s) = catch_up(&pool, "together", true).await;
    print_read("catch-up", "outlast-tgthr", "event", n, s, Vec::new());
    let (n, s) = catch_up_hand(&pool).await;
    print_read("catch-up", "hand-sql", "event", n, s, Vec::new());

    for poll in [Duration::from_secs(1), Duration::from_millis(50)] {
        let lat = live(&pool, poll).await;
        print_read(
            "live",
            &format!("outlast-{}ms", poll.as_millis()),
            "event",
            300,
            6.0,
            lat,
        );
    }
    println!(
        "read_all latency is per page of {PAGE}; live latency is from the append, before its commit, to the apply"
    );
}
