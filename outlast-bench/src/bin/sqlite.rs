use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use outlast::outbox::BoxError;
use outlast::sqlite::outbox::{self, Dispatcher, DispatcherConfig, Message, Transport};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};

fn micros() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

#[derive(Clone)]
struct Record {
    latencies: Arc<Mutex<Vec<u64>>>,
    received: Arc<AtomicUsize>,
    done: Arc<tokio::sync::Notify>,
    expected: usize,
}

impl Transport for Record {
    fn kinds(&self) -> Vec<String> {
        vec!["bench".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let sent = message.payload["t"].as_u64().unwrap();
        self.latencies
            .lock()
            .unwrap()
            .push(micros().saturating_sub(sent));
        if self.received.fetch_add(1, Ordering::SeqCst) + 1 == self.expected {
            self.done.notify_waiters();
        }
        Ok(())
    }
}

struct Load {
    name: &'static str,
    producers: usize,
    each: usize,
    pause: Duration,
}

async fn open(dir: &std::path::Path, round: usize) -> SqlitePool {
    let path = dir.join(format!("bench-{round}.db"));
    let options = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))
        .unwrap()
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(30));
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    for sql in outbox::MIGRATIONS {
        sqlx::raw_sql(*sql).execute(&pool).await.unwrap();
    }
    sqlx::raw_sql("CREATE TABLE wallet (id TEXT PRIMARY KEY, balance INTEGER NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    pool
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    let i = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[i] as f64 / 1000.0
}

async fn run(pool: SqlitePool, wakes: bool, load: &Load) -> (f64, f64) {
    let expected = load.producers * load.each;
    let record = Record {
        latencies: Arc::new(Mutex::new(Vec::with_capacity(expected))),
        received: Arc::new(AtomicUsize::new(0)),
        done: Arc::new(tokio::sync::Notify::new()),
        expected,
    };
    let dispatcher = Dispatcher::new(
        pool.clone(),
        record.clone(),
        DispatcherConfig {
            concurrency: 16,
            ..DispatcherConfig::default()
        },
    );
    let wake = dispatcher.wake();
    let stop = Arc::new(tokio::sync::Notify::new());
    let stopping = stop.clone();
    let running = tokio::spawn(async move {
        dispatcher
            .run(async move { stopping.notified().await })
            .await;
    });

    let finished = record.done.notified();
    tokio::pin!(finished);
    finished.as_mut().enable();
    let started = Instant::now();
    let mut producers = Vec::new();
    for p in 0..load.producers {
        let pool = pool.clone();
        let wake = wake.clone();
        let (each, pause) = (load.each, load.pause);
        producers.push(tokio::spawn(async move {
            for n in 0..each {
                let key = format!("k{p}-{n}");
                let mut tx = pool.begin().await.unwrap();
                sqlx::query("INSERT INTO wallet (id, balance) VALUES (?1, 1) ON CONFLICT (id) DO UPDATE SET balance = balance + 1")
                    .bind(&key)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                outbox::publish(&mut *tx, &key, "bench", &serde_json::json!({ "t": micros() }))
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                if wakes {
                    wake.wake();
                }
                if !pause.is_zero() {
                    tokio::time::sleep(pause).await;
                }
            }
        }));
    }
    for producer in producers {
        producer.await.unwrap();
    }
    let published = started.elapsed();
    tokio::time::timeout(Duration::from_secs(120), finished)
        .await
        .expect("every message is sent");
    stop.notify_waiters();
    let _ = tokio::time::timeout(Duration::from_secs(5), running).await;
    pool.close().await;

    let mut sorted = record.latencies.lock().unwrap().clone();
    sorted.sort_unstable();
    let rate = expected as f64 / published.as_secs_f64();
    println!(
        "{:<8} {:<12} msgs={:<6} publish={:>8.0}/s  latency ms p50={:>7.1} p95={:>7.1} p99={:>7.1} max={:>7.1}",
        load.name,
        if wakes { "sqlite-wake" } else { "sqlite-poll" },
        expected,
        rate,
        percentile(&sorted, 0.50),
        percentile(&sorted, 0.95),
        percentile(&sorted, 0.99),
        percentile(&sorted, 1.0),
    );
    (rate, percentile(&sorted, 0.99))
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let rounds: usize = std::env::var("ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let only = std::env::var("LOAD").ok();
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
    ];
    let dir = std::env::temp_dir().join(format!("outlast-bench-sqlite-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut round_id = 0;
    for load in loads
        .iter()
        .filter(|l| only.as_deref().is_none_or(|o| o == l.name))
    {
        let mut results: [Vec<(f64, f64)>; 2] = [Vec::new(), Vec::new()];
        for round in 0..rounds {
            for k in 0..2 {
                let m = (k + round) % 2;
                round_id += 1;
                results[m].push(run(open(&dir, round_id).await, m == 1, load).await);
            }
        }
        println!("== {} median of {rounds}", load.name);
        for (m, r) in results.iter().enumerate() {
            let mut rate: Vec<f64> = r.iter().map(|x| x.0).collect();
            let mut p99: Vec<f64> = r.iter().map(|x| x.1).collect();
            rate.sort_by(f64::total_cmp);
            p99.sort_by(f64::total_cmp);
            println!(
                "{:<12} publish/s median={:>6.0} [{:>5.0}..{:>5.0}]  p99 ms median={:>6.1} [{:>5.1}..{:>5.1}]",
                if m == 1 { "sqlite-wake" } else { "sqlite-poll" },
                rate[rate.len() / 2],
                rate[0],
                rate[rate.len() - 1],
                p99[p99.len() / 2],
                p99[0],
                p99[p99.len() - 1]
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
