use std::time::Duration;

use outlast::deadline::{self, BoxError, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig};
use outlast_testkit::Postgres;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgConnection, PgPool};

#[path = "../shared.rs"]
mod shared;

use shared::{Record, Stop, median, percentile, print_statements, reset_statements, start, stats};

const PGMQ: &str = include_str!("../../competitors/pgmq/pgmq.sql");
const WALLET: &str = "CREATE TABLE wallet (id text PRIMARY KEY, balance bigint NOT NULL)";
const PROCESSES: usize = 2;
const EACH_TAKES: usize = 16;

#[derive(Clone)]
struct Expire(Record);

impl DeadlineHandler for Expire {
    fn kinds(&self) -> Vec<String> {
        vec!["bench".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let key = deadline.payload["key"].as_str().unwrap_or_default();
        let at: i64 = sqlx::query_scalar(
            "UPDATE wallet SET balance = balance - 1 WHERE id = $1 RETURNING (EXTRACT(EPOCH FROM clock_timestamp()) * 1e6)::int8",
        )
        .bind(key)
        .fetch_one(conn)
        .await?;
        self.0
            .handled_at(deadline.payload["due"].as_i64().unwrap(), at);
        Ok(())
    }

    async fn handle_many(
        &self,
        conn: &mut PgConnection,
        deadlines: &[Deadline],
    ) -> Result<(), BoxError> {
        let keys: Vec<&str> = deadlines
            .iter()
            .map(|d| d.payload["key"].as_str().unwrap_or_default())
            .collect();
        let at: Vec<i64> = sqlx::query_scalar(
            "UPDATE wallet SET balance = balance - 1 WHERE id = ANY($1) RETURNING (EXTRACT(EPOCH FROM clock_timestamp()) * 1e6)::int8",
        )
        .bind(&keys)
        .fetch_all(conn)
        .await?;
        let at = at.into_iter().max().unwrap_or_default();
        for deadline in deadlines {
            self.0
                .handled_at(deadline.payload["due"].as_i64().unwrap(), at);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum System {
    OutlastSlow,
    Notify,
    NotifySlow,
    NotifyBatch,
    Outlast,
    OutlastWide,
    OutlastConcurrent,
    OutlastBatch,
    OutlastBatchConcurrent,
    Pgmq,
    PgmqConcurrent,
}

impl System {
    fn name(self) -> &'static str {
        match self {
            System::OutlastSlow => "outlast-2-1s",
            System::Notify => "notify-2",
            System::NotifySlow => "notify-2-1s",
            System::NotifyBatch => "notify-2c4b16",
            System::Outlast => "outlast-2",
            System::OutlastWide => "outlast-2x16",
            System::OutlastConcurrent => "outlast-2c16",
            System::OutlastBatch => "outlast-2b16",
            System::OutlastBatchConcurrent => "outlast-2c4b16",
            System::Pgmq => "pgmq",
            System::PgmqConcurrent => "pgmq-c4",
        }
    }

    fn config(self) -> WorkerConfig {
        match self {
            System::OutlastSlow | System::NotifySlow => {
                let mut changed = WorkerConfig::default();
                changed.poll_interval = Duration::from_secs(1);
                changed
            }
            System::OutlastConcurrent => {
                let mut changed = WorkerConfig::default();
                changed.concurrency = EACH_TAKES;
                changed
            }
            System::OutlastBatch => {
                let mut changed = WorkerConfig::default();
                changed.batch = EACH_TAKES as u32;
                changed
            }
            System::OutlastBatchConcurrent | System::NotifyBatch => {
                let mut changed = WorkerConfig::default();
                changed.concurrency = 4;
                changed.batch = EACH_TAKES as u32;
                changed
            }
            _ => WorkerConfig::default(),
        }
    }

    fn workers(self) -> usize {
        match self {
            System::OutlastWide => EACH_TAKES,
            _ => 1,
        }
    }
}

struct Load {
    name: &'static str,
    producers: usize,
    each: usize,
    pause: Duration,
    after: Duration,
    together: bool,
    waiting: i64,
}

struct Outcome {
    p50: f64,
    p99: f64,
    max: f64,
    commits: f64,
    wal: f64,
}

async fn process_pool(db: &Postgres, connections: u32) -> PgPool {
    let probe = db.pool().await;
    let options = probe.connect_options();
    let pool = PgPoolOptions::new()
        .max_connections(connections)
        .connect_with((*options).clone())
        .await
        .unwrap();
    probe.close().await;
    pool
}

fn pgmq_worker(pool: PgPool, record: Record, stop: Stop) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let reading = sqlx::query_as::<_, (i64, serde_json::Value)>(
                "SELECT msg_id, message FROM pgmq.read_with_poll('bench', 30, $1, 1, 100)",
            )
            .bind(i32::try_from(EACH_TAKES).unwrap())
            .fetch_all(&pool);
            let read = tokio::select! {
                () = stop.clone().stopped() => break,
                read = reading => read.unwrap(),
            };
            if read.is_empty() {
                continue;
            }
            let mut tx = pool.begin().await.unwrap();
            let keys: Vec<String> = read
                .iter()
                .map(|(_, m)| m["key"].as_str().unwrap().to_owned())
                .collect();
            let at: Vec<i64> = sqlx::query_scalar(
                "UPDATE wallet SET balance = balance - 1 WHERE id = ANY($1) RETURNING (EXTRACT(EPOCH FROM clock_timestamp()) * 1e6)::int8",
            )
            .bind(&keys)
            .fetch_all(&mut *tx)
            .await
            .unwrap();
            let at = at.into_iter().max().unwrap();
            for (_, message) in &read {
                record.handled_at(message["due"].as_i64().unwrap(), at);
            }
            let ids: Vec<i64> = read.iter().map(|(id, _)| *id).collect();
            sqlx::query("SELECT pgmq.delete('bench', $1)")
                .bind(&ids)
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        pool.close().await;
    })
}

async fn database_now(conn: impl sqlx::PgExecutor<'_>) -> i64 {
    sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM now()) * 1e6)::int8")
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn schedule(system: System, pool: &PgPool, key: &str, due: Option<i64>, after: Duration) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO wallet (id, balance) VALUES ($1, 1)")
        .bind(key)
        .execute(&mut *tx)
        .await
        .unwrap();
    let now = database_now(&mut *tx).await;
    let due = due.unwrap_or(now + i64::try_from(after.as_micros()).unwrap());
    let payload = serde_json::json!({ "key": key, "due": due });
    let after = Duration::from_micros(u64::try_from(due - now).unwrap_or(0));
    match system {
        System::Pgmq | System::PgmqConcurrent => {
            sqlx::query("SELECT pgmq.send('bench', $1, to_timestamp($2::float8 / 1e6))")
                .bind(&payload)
                .bind(due)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        _ => {
            deadline::schedule(&mut *tx, "bench", &payload, after)
                .await
                .unwrap();
        }
    }
    tx.commit().await.unwrap();
}

async fn run(system: System, load: &Load) -> Outcome {
    let migrations: Vec<&'static str> = match system {
        System::Pgmq | System::PgmqConcurrent => vec![WALLET, PGMQ, "SELECT pgmq.create('bench')"],
        _ => deadline::MIGRATIONS
            .iter()
            .map(|migration| migration.sql)
            .chain([WALLET])
            .collect(),
    };
    let idle = std::env::var_os("MEASURE_IDLE").is_some()
        && !matches!(system, System::Pgmq | System::PgmqConcurrent);
    let statements = idle || std::env::var_os("STATEMENTS").is_some();
    let db = start(migrations, statements).await;
    let probe = db.pool().await;
    if load.waiting > 0 {
        let fill = match system {
            System::Pgmq | System::PgmqConcurrent => {
                "SELECT pgmq.send_batch('bench', ARRAY(SELECT jsonb_build_object('key', 'w' || g) \
                 FROM generate_series(1, $1) g), 3600)"
            }
            _ => {
                "INSERT INTO outlast_deadline (id, kind, payload, due_at, first_due_at) \
                 SELECT gen_random_uuid(), 'bench', jsonb_build_object('key', 'w' || g), \
                 now() + interval '1 hour', now() + interval '1 hour' FROM generate_series(1, $1) g"
            }
        };
        sqlx::query(fill)
            .bind(load.waiting)
            .execute(&probe)
            .await
            .unwrap();
        sqlx::raw_sql("VACUUM ANALYZE")
            .execute(&probe)
            .await
            .unwrap();
    }
    if statements && !load.together {
        reset_statements(&probe).await;
    }
    let expected = load.producers * load.each;
    let record = Record::new(expected);
    let finished = record.done.notified();
    tokio::pin!(finished);
    finished.as_mut().enable();
    let (stopper, stop) = tokio::sync::watch::channel(false);
    let stop = Stop(stop);
    let before = stats(&probe).await;

    let notifying = matches!(
        system,
        System::Notify | System::NotifySlow | System::NotifyBatch
    );
    let mut tasks = Vec::new();
    for _ in 0..PROCESSES {
        match system {
            System::Pgmq => tasks.push(pgmq_worker(db.pool().await, record.clone(), stop.clone())),
            System::PgmqConcurrent => {
                for _ in 0..4 {
                    tasks.push(pgmq_worker(db.pool().await, record.clone(), stop.clone()));
                }
            }
            _ => {
                let workers = system.workers();
                let pool = process_pool(
                    &db,
                    u32::try_from(workers * system.config().concurrency.max(1))
                        .unwrap()
                        .max(8)
                        + 1,
                )
                .await;
                for _ in 0..workers {
                    let worker =
                        DeadlineWorker::new(pool.clone(), Expire(record.clone()), system.config());
                    if notifying {
                        let wake = worker.wake();
                        let listening = pool.clone();
                        let stopping = stop.clone();
                        tasks.push(tokio::spawn(async move {
                            deadline::wake_on_notify(&listening, wake, stopping.stopped())
                                .await
                                .unwrap();
                        }));
                    }
                    let stop = stop.clone();
                    tasks.push(tokio::spawn(async move {
                        worker.run(stop.stopped()).await;
                    }));
                }
            }
        }
    }

    if notifying {
        outlast_testkit::eventually("both listeners", || async {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE state = 'idle' AND query LIKE 'LISTEN %outlast_deadline%'",
            ).fetch_one(&probe).await.unwrap();
            (count == PROCESSES as i64).then_some(())
        }).await;
    }
    if idle {
        reset_statements(&probe).await;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let calls: i64 = sqlx::query_scalar(
            "SELECT calls FROM pg_stat_statements WHERE query LIKE 'WITH taken AS (%outlast_deadline%'",
        ).fetch_one(&probe).await.unwrap();
        println!(
            "{} idle claims in 10 s across {PROCESSES} workers: {calls}",
            system.name()
        );
        reset_statements(&probe).await;
    }
    let notifier = notifying.then(|| deadline::Notifier::new(probe.clone()));
    let wave = database_now(&probe).await + i64::try_from(load.after.as_micros()).unwrap();
    let mut producers = Vec::new();
    for p in 0..load.producers {
        let pool = db.pool().await;
        let (each, pause, after, together) = (load.each, load.pause, load.after, load.together);
        let notifier = notifier.clone();
        producers.push(tokio::spawn(async move {
            for n in 0..each {
                let due = together.then_some(wave);
                schedule(system, &pool, &format!("k{p}-{n}"), due, after).await;
                if let Some(notifier) = &notifier {
                    notifier.notify();
                }
                if !pause.is_zero() {
                    tokio::time::sleep(pause).await;
                }
            }
            pool.close().await;
        }));
    }
    for producer in producers {
        producer.await.unwrap();
    }
    assert!(
        !load.together || database_now(&probe).await < wave,
        "the producers finished after the wave was due"
    );
    if std::env::var_os("ANALYZE").is_some() {
        sqlx::raw_sql("ANALYZE").execute(&probe).await.unwrap();
    }
    if statements && load.together {
        reset_statements(&probe).await;
    }
    tokio::time::timeout(Duration::from_secs(600), finished)
        .await
        .expect("every deadline runs");
    stopper.send(true).unwrap();
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(70), task)
            .await
            .expect("a worker stops")
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let after = stats(&probe).await;
    if statements {
        print_statements(&probe, system.name(), "deadline", expected).await;
    }
    let completed: i64 = sqlx::query_scalar("SELECT count(*) FROM wallet WHERE balance = 0")
        .fetch_one(&probe)
        .await
        .unwrap();
    assert_eq!(completed, expected as i64);
    probe.close().await;

    let mut sorted = record.latencies.lock().unwrap().clone();
    sorted.sort_unstable();
    assert_eq!(sorted.len(), expected);
    if load.together {
        println!(
            "{} wave through last handler write: {:.0}/s",
            system.name(),
            expected as f64 * 1000.0 / percentile(&sorted, 1.0)
        );
    }
    let outcome = Outcome {
        p50: percentile(&sorted, 0.50),
        p99: percentile(&sorted, 0.99),
        max: percentile(&sorted, 1.0),
        commits: (after[0] - before[0]) as f64 / expected as f64,
        wal: (after[1] - before[1]) as f64 / expected as f64,
    };
    println!(
        "{:<8} {:<13} deadlines={:<6} late ms p50={:>8.1} p99={:>8.1} max={:>8.1}  commits/deadline={:>5.2} wal B/deadline={:>6.0}",
        load.name,
        system.name(),
        expected,
        outcome.p50,
        outcome.p99,
        outcome.max,
        outcome.commits,
        outcome.wal
    );
    outcome
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let rounds: usize = std::env::var("ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let only = std::env::var("LOAD").ok();
    let chosen = std::env::var("SYSTEMS").ok();
    let systems: Vec<System> = [
        System::OutlastSlow,
        System::Outlast,
        System::Notify,
        System::NotifySlow,
        System::NotifyBatch,
        System::OutlastWide,
        System::OutlastConcurrent,
        System::OutlastBatch,
        System::OutlastBatchConcurrent,
        System::Pgmq,
        System::PgmqConcurrent,
    ]
    .into_iter()
    .filter(|s| {
        chosen
            .as_deref()
            .is_none_or(|c| c.split(',').any(|n| n == s.name()))
    })
    .collect();
    let loads = [
        Load {
            name: "immediate",
            producers: 1,
            each: 300,
            pause: Duration::from_millis(20),
            after: Duration::ZERO,
            together: false,
            waiting: 0,
        },
        Load {
            name: "spread",
            producers: 1,
            each: 300,
            pause: Duration::from_millis(20),
            after: Duration::from_secs(1),
            together: false,
            waiting: 0,
        },
        Load {
            name: "backlog",
            producers: 1,
            each: 300,
            pause: Duration::from_millis(20),
            after: Duration::from_secs(1),
            together: false,
            waiting: 500_000,
        },
        Load {
            name: "wave",
            producers: 8,
            each: 1500,
            pause: Duration::ZERO,
            after: Duration::from_secs(10),
            together: true,
            waiting: 0,
        },
    ];
    for load in loads
        .iter()
        .filter(|l| only.as_deref().is_none_or(|o| o == l.name))
    {
        let mut results: Vec<Vec<Outcome>> = systems.iter().map(|_| Vec::new()).collect();
        for round in 0..rounds {
            for k in 0..systems.len() {
                let i = (k + round) % systems.len();
                results[i].push(run(systems[i], load).await);
            }
        }
        println!("== {} median of {rounds} [min..max]", load.name);
        for (system, outcomes) in systems.iter().zip(&results) {
            let p50 = median(outcomes.iter().map(|o| o.p50).collect());
            let p99 = median(outcomes.iter().map(|o| o.p99).collect());
            let max = median(outcomes.iter().map(|o| o.max).collect());
            let commits = median(outcomes.iter().map(|o| o.commits).collect());
            let wal = median(outcomes.iter().map(|o| o.wal).collect());
            println!(
                "{:<13} late ms p50={:>8.1} p99={:>8.1} [{:>7.1}..{:>7.1}] max={:>8.1}  commits/deadline={:>5.2} wal B/deadline={:>6.0}",
                system.name(),
                p50.0,
                p99.0,
                p99.1,
                p99.2,
                max.0,
                commits.0,
                wal.0
            );
        }
    }
}
