use std::future::Future;
use std::time::{Duration, Instant};

use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use outlast_testkit::Postgres;

#[path = "../shared.rs"]
mod shared;

use shared::{
    Record, Stop, median, micros, percentile, print_statements, reset_statements, start, stats,
};
use sqlx::PgPool;

const PGMQ: &str = include_str!("../../competitors/pgmq/pgmq.sql");
const WALLET: &str = "CREATE TABLE wallet (id text PRIMARY KEY, balance bigint NOT NULL)";
const WORKERS: usize = 2;
const EACH_TAKES: usize = 16;

impl Transport for Record {
    fn kinds(&self) -> Vec<String> {
        vec!["bench".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        self.handled(message.payload["t"].as_u64().unwrap());
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum System {
    OutlastPoll,
    OutlastPoll100,
    OutlastExtend,
    OutlastPoll50,
    OutlastNotify,
    Pgmq,
}

impl System {
    fn name(self) -> &'static str {
        match self {
            System::OutlastPoll => "outlast-poll-500",
            System::OutlastPoll100 => "outlast-poll-100",
            System::OutlastExtend => "outlast-extend",
            System::OutlastPoll50 => "outlast-poll-50",
            System::OutlastNotify => "outlast-notify",
            System::Pgmq => "pgmq",
        }
    }

    fn poll_interval(self) -> Duration {
        match self {
            System::OutlastPoll100 | System::OutlastExtend => Duration::from_millis(100),
            System::OutlastPoll50 => Duration::from_millis(50),
            _ => Duration::from_millis(500),
        }
    }
}

const IDLE: Duration = Duration::from_secs(10);

struct Load {
    name: &'static str,
    producers: usize,
    each: usize,
    pause: Duration,
}

struct Outcome {
    rate: f64,
    p50: f64,
    p99: f64,
    commits: f64,
    wal: f64,
    fsyncs: f64,
}

async fn produce<F, Fut>(load: &Load, db: &Postgres, enqueue: F) -> Duration
where
    F: Fn(PgPool, String) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let started = Instant::now();
    let mut producers = Vec::new();
    for p in 0..load.producers {
        let pool = db.pool().await;
        let enqueue = enqueue.clone();
        let (each, pause) = (load.each, load.pause);
        producers.push(tokio::spawn(async move {
            for n in 0..each {
                enqueue(pool.clone(), format!("k{p}-{n}")).await;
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
    started.elapsed()
}

async fn credit(tx: &mut sqlx::PgConnection, key: &str) {
    sqlx::query(
        "INSERT INTO wallet (id, balance) VALUES ($1, 1) \
         ON CONFLICT (id) DO UPDATE SET balance = wallet.balance + 1",
    )
    .bind(key)
    .execute(&mut *tx)
    .await
    .unwrap();
}

fn outlast_worker(
    system: System,
    db_pool: PgPool,
    listening: PgPool,
    record: Record,
    stop: Stop,
    tasks: &mut Vec<tokio::task::JoinHandle<()>>,
) {
    let dispatcher = Dispatcher::new(db_pool.clone(), record, {
        let mut changed = DispatcherConfig::default();
        changed.concurrency = EACH_TAKES;
        changed.poll_interval = system.poll_interval();
        if system == System::OutlastExtend {
            changed.extend_up_to = Some(Duration::from_secs(600));
        }
        changed
    });
    if system == System::OutlastNotify {
        let wake = dispatcher.wake();
        let stopping = stop.clone();
        tasks.push(tokio::spawn(async move {
            outbox::wake_on_notify(&listening, wake, stopping.stopped())
                .await
                .unwrap();
            listening.close().await;
        }));
    }
    tasks.push(tokio::spawn(async move {
        dispatcher.run(stop.stopped()).await;
        db_pool.close().await;
    }));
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
            let ids: Vec<i64> = read.iter().map(|(id, _)| *id).collect();
            for (_, message) in &read {
                record.handled(message["t"].as_u64().unwrap());
            }
            sqlx::query("SELECT pgmq.delete('bench', $1)")
                .bind(&ids)
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
    })
}

async fn run(system: System, load: &Load) -> Outcome {
    let migrations: Vec<&'static str> = match system {
        System::Pgmq => vec![WALLET, PGMQ, "SELECT pgmq.create('bench')"],
        _ => outbox::MIGRATIONS
            .iter()
            .map(|migration| migration.sql)
            .chain([WALLET])
            .collect(),
    };
    let statements = std::env::var_os("STATEMENTS").is_some();
    let db = start(migrations, statements).await;
    let probe = db.pool().await;
    if statements {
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

    let mut tasks = Vec::new();
    for _ in 0..WORKERS {
        let pool = db.pool().await;
        match system {
            System::Pgmq => tasks.push(pgmq_worker(pool, record.clone(), stop.clone())),
            _ => outlast_worker(
                system,
                pool,
                db.pool().await,
                record.clone(),
                stop.clone(),
                &mut tasks,
            ),
        }
    }
    let notifier = (system == System::OutlastNotify).then_some(db.pool().await);
    let notifier = notifier.map(outbox::Notifier::new);

    let published = match system {
        System::Pgmq => {
            produce(load, &db, |pool: PgPool, key: String| async move {
                let mut tx = pool.begin().await.unwrap();
                credit(&mut tx, &key).await;
                sqlx::query("SELECT pgmq.send('bench', $1)")
                    .bind(serde_json::json!({ "key": key, "t": micros() }))
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            })
            .await
        }
        _ => {
            produce(load, &db, move |pool: PgPool, key: String| {
                let notifier = notifier.clone();
                async move {
                    let mut tx = pool.begin().await.unwrap();
                    credit(&mut tx, &key).await;
                    outbox::publish(
                        &mut *tx,
                        &key,
                        "bench",
                        &serde_json::json!({ "t": micros() }),
                    )
                    .await
                    .unwrap();
                    tx.commit().await.unwrap();
                    if let Some(notifier) = &notifier {
                        notifier.notify();
                    }
                }
            })
            .await
        }
    };
    if expected == 0 {
        tokio::time::sleep(IDLE).await;
    } else {
        tokio::time::timeout(Duration::from_secs(300), finished)
            .await
            .expect("every message is handled");
    }
    stopper.send(true).unwrap();
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("a worker stops")
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let after = stats(&probe).await;
    if statements && expected > 0 {
        print_statements(&probe, system.name(), "message", expected).await;
    }
    probe.close().await;

    let mut sorted = record.latencies.lock().unwrap().clone();
    sorted.sort_unstable();
    if sorted.is_empty() {
        sorted.push(0);
    }
    let per = if expected == 0 {
        IDLE.as_secs_f64()
    } else {
        expected as f64
    };
    let outcome = Outcome {
        rate: if expected == 0 {
            0.0
        } else {
            expected as f64 / published.as_secs_f64()
        },
        p50: percentile(&sorted, 0.50),
        p99: percentile(&sorted, 0.99),
        commits: (after[0] - before[0]) as f64 / per,
        wal: (after[1] - before[1]) as f64 / per,
        fsyncs: (after[2] - before[2]) as f64 / per,
    };
    println!(
        "{:<8} {:<15} msgs={:<6} publish={:>7.0}/s  latency ms p50={:>7.1} p99={:>7.1}  commits/{}={:>5.2} wal B/{}={:>6.0} fsyncs/{}={:>5.2}",
        load.name,
        system.name(),
        expected,
        outcome.rate,
        outcome.p50,
        outcome.p99,
        unit(load),
        outcome.commits,
        unit(load),
        outcome.wal,
        unit(load),
        outcome.fsyncs
    );
    outcome
}

fn unit(load: &Load) -> &'static str {
    if load.producers == 0 { "s" } else { "msg" }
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
        System::OutlastPoll,
        System::OutlastPoll100,
        System::OutlastExtend,
        System::OutlastPoll50,
        System::OutlastNotify,
        System::Pgmq,
    ]
    .into_iter()
    .filter(|s| {
        chosen
            .as_deref()
            .is_none_or(|c| c.split(',').any(|name| name == s.name()))
    })
    .collect();
    let loads = [
        Load {
            name: "trickle",
            producers: 1,
            each: 300,
            pause: Duration::from_millis(20),
        },
        Load {
            name: "burst",
            producers: 8,
            each: 1500,
            pause: Duration::ZERO,
        },
        Load {
            name: "idle",
            producers: 0,
            each: 0,
            pause: Duration::ZERO,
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
            let rate = median(outcomes.iter().map(|o| o.rate).collect());
            let p50 = median(outcomes.iter().map(|o| o.p50).collect());
            let p99 = median(outcomes.iter().map(|o| o.p99).collect());
            let commits = median(outcomes.iter().map(|o| o.commits).collect());
            let wal = median(outcomes.iter().map(|o| o.wal).collect());
            let fsyncs = median(outcomes.iter().map(|o| o.fsyncs).collect());
            println!(
                "{:<15} publish/s={:>6.0} [{:>5.0}..{:>5.0}]  p50 ms={:>6.1}  p99 ms={:>6.1} [{:>5.1}..{:>5.1}]  commits/{}={:>5.2} wal B/{}={:>6.0} fsyncs/{}={:>5.2}",
                system.name(),
                rate.0,
                rate.1,
                rate.2,
                p50.0,
                p99.0,
                p99.1,
                p99.2,
                unit(load),
                commits.0,
                unit(load),
                wal.0,
                unit(load),
                fsyncs.0
            );
        }
    }
}
