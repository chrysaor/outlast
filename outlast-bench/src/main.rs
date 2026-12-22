use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use outlast_testkit::Postgres;
use sqlx::PgPool;
use sqlx::postgres::PgListener;

const NOTIFY_TRIGGER: &str = "CREATE FUNCTION outlast_outbox_notify() RETURNS trigger LANGUAGE plpgsql AS \
     $$ BEGIN PERFORM pg_notify('outlast_outbox', ''); RETURN NULL; END $$; \
     CREATE TRIGGER outlast_outbox_notify AFTER INSERT ON outlast_outbox \
     FOR EACH STATEMENT EXECUTE FUNCTION outlast_outbox_notify()";

fn micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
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
        let sent: u64 = message.payload["t"].as_u64().unwrap();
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

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Poll,
    Trigger,
    TriggerNoWake,
    AfterCommit,
    Coalesced,
    FastPoll,
    Library,
    Spaced5,
    Spaced20,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Poll => "poll",
            Mode::Trigger => "trigger",
            Mode::TriggerNoWake => "trig-nowake",
            Mode::AfterCommit => "after-commit",
            Mode::Coalesced => "coalesced",
            Mode::FastPoll => "poll-5ms",
            Mode::Library => "library",
            Mode::Spaced5 => "spaced-5ms",
            Mode::Spaced20 => "spaced-20ms",
        }
    }
}

#[derive(Clone)]
struct Notifier(Arc<tokio::sync::Notify>, Arc<tokio::task::AbortHandle>);

impl Notifier {
    fn start(pool: PgPool, gap: Duration) -> Notifier {
        let pending = Arc::new(tokio::sync::Notify::new());
        let waiting = pending.clone();
        let task = tokio::spawn(async move {
            loop {
                waiting.notified().await;
                let _ = sqlx::query("SELECT pg_notify('outlast_outbox', '')")
                    .execute(&pool)
                    .await;
                if !gap.is_zero() {
                    tokio::time::sleep(gap).await;
                }
            }
        });
        Notifier(pending, Arc::new(task.abort_handle()))
    }

    fn wake(&self) {
        self.0.notify_one();
    }
}

async fn publish_one(pool: &PgPool, key: &str) {
    let mut tx = pool.begin().await.unwrap();
    outbox::publish(
        &mut *tx,
        key,
        "bench",
        &serde_json::json!({ "t": micros() }),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i] as f64 / 1000.0
}

struct Load {
    name: &'static str,
    producers: usize,
    each: usize,
    pause: Duration,
}

async fn run(db: &Postgres, mode: Mode, load: &Load, concurrency: usize) -> (f64, f64) {
    let notify = !matches!(mode, Mode::Poll | Mode::FastPoll);
    let pool = db.pool().await;
    sqlx::raw_sql("TRUNCATE outlast_outbox")
        .execute(&pool)
        .await
        .unwrap();
    let mut left = 0;
    for _ in 0..50 {
        left = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'LISTEN %' AND pid <> pg_backend_pid()",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if left == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(left, 0, "no listener of an earlier run is left");
    let expected = load.producers * load.each;
    let record = Record {
        latencies: Arc::new(Mutex::new(Vec::with_capacity(expected))),
        received: Arc::new(AtomicUsize::new(0)),
        done: Arc::new(tokio::sync::Notify::new()),
        expected,
    };
    let stop = Arc::new(tokio::sync::Notify::new());
    let mut dispatchers = Vec::new();
    let mut listeners = Vec::new();
    for _ in 0..2 {
        let dispatcher = Dispatcher::new(db.pool().await, record.clone(), {
            let mut changed = DispatcherConfig::default();
            changed.concurrency = concurrency;
            changed.poll_interval = if mode == Mode::FastPoll {
                Duration::from_millis(5)
            } else {
                DispatcherConfig::default().poll_interval
            };
            changed
        });
        if mode == Mode::Library {
            let pool = db.pool().await;
            let wake = dispatcher.wake();
            listeners.push(tokio::spawn(async move {
                let _ = outbox::wake_on_notify(&pool, wake, std::future::pending()).await;
            }));
        } else if notify {
            let wake = dispatcher.wake();
            let mut listener = PgListener::connect_with(&db.pool().await).await.unwrap();
            listener.listen("outlast_outbox").await.unwrap();
            let wakes = mode != Mode::TriggerNoWake;
            listeners.push(tokio::spawn(async move {
                while listener.recv().await.is_ok() {
                    if wakes {
                        wake.wake();
                    }
                }
            }));
        }
        let stop = stop.clone();
        dispatchers.push(tokio::spawn(async move {
            dispatcher.run(async move { stop.notified().await }).await;
        }));
    }
    tokio::time::sleep(Duration::from_millis(700)).await;

    let done = record.done.clone();
    let finished = done.notified();
    tokio::pin!(finished);
    finished.as_mut().enable();
    let started = Instant::now();
    let gap = match mode {
        Mode::Spaced5 => Duration::from_millis(5),
        Mode::Spaced20 => Duration::from_millis(20),
        _ => Duration::ZERO,
    };
    let notifier = Notifier::start(db.pool().await, gap);
    let library = outbox::Notifier::new(db.pool().await);
    let mut producers = Vec::new();
    for p in 0..load.producers {
        let pool = pool.clone();
        let notifier = notifier.clone();
        let library = library.clone();
        let each = load.each;
        let pause = load.pause;
        producers.push(tokio::spawn(async move {
            for n in 0..each {
                publish_one(&pool, &format!("k{p}-{n}")).await;
                match mode {
                    Mode::AfterCommit => {
                        sqlx::query("SELECT pg_notify('outlast_outbox', '')")
                            .execute(&pool)
                            .await
                            .unwrap();
                    }
                    Mode::Coalesced | Mode::Spaced5 | Mode::Spaced20 => notifier.wake(),
                    Mode::Library => library.notify(),
                    _ => {}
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
    let elapsed = started.elapsed();
    stop.notify_waiters();
    for d in dispatchers {
        let _ = tokio::time::timeout(Duration::from_secs(5), d).await;
    }
    notifier.1.abort();
    for listener in listeners {
        listener.abort();
        let _ = listener.await;
    }
    pool.close().await;

    let mut sorted = record.latencies.lock().unwrap().clone();
    sorted.sort_unstable();
    println!(
        "{:<8} {:<12} msgs={:<6} publish={:>8.0}/s end_to_end={:>8.0}/s  latency ms p50={:>7.1} p95={:>7.1} p99={:>7.1} max={:>7.1}",
        load.name,
        mode.name(),
        expected,
        expected as f64 / published.as_secs_f64(),
        expected as f64 / elapsed.as_secs_f64(),
        percentile(&sorted, 0.50),
        percentile(&sorted, 0.95),
        percentile(&sorted, 0.99),
        percentile(&sorted, 1.0),
    );
    (
        expected as f64 / published.as_secs_f64(),
        percentile(&sorted, 0.99),
    )
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let rounds: usize = std::env::var("ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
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
    let plain = Postgres::start(outlast::outbox::MIGRATIONS.iter().map(|m| m.sql)).await;
    let triggered = Postgres::start(outlast::outbox::MIGRATIONS.iter().map(|m| m.sql)).await;
    sqlx::raw_sql(NOTIFY_TRIGGER)
        .execute(&triggered.pool().await)
        .await
        .unwrap();
    let modes = [
        Mode::Poll,
        Mode::Library,
        Mode::FastPoll,
        Mode::Coalesced,
        Mode::Spaced5,
        Mode::Spaced20,
        Mode::AfterCommit,
        Mode::Trigger,
        Mode::TriggerNoWake,
    ];
    let only = std::env::var("LOAD").ok();
    for load in loads
        .iter()
        .filter(|l| only.as_deref().is_none_or(|o| o == l.name))
    {
        let mut results: Vec<Vec<(f64, f64)>> = vec![Vec::new(); modes.len()];
        for round in 0..rounds {
            for k in 0..modes.len() {
                let m = (k + round) % modes.len();
                let db = if matches!(modes[m], Mode::Trigger | Mode::TriggerNoWake) {
                    &triggered
                } else {
                    &plain
                };
                results[m].push(run(db, modes[m], load, 16).await);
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
                modes[m].name(),
                rate[rate.len() / 2],
                rate[0],
                rate[rate.len() - 1],
                p99[p99.len() / 2],
                p99[0],
                p99[p99.len() - 1]
            );
        }
    }
}
