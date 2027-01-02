use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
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
const PREFILL: usize = 2400;
const WORKERS: usize = 2;
const EACH_TAKES: usize = 16;

fn group_size(load: &str) -> Option<usize> {
    match load {
        "pair" => Some(2),
        "eight" => Some(8),
        "nine" => Some(9),
        "sixteen" => Some(16),
        "seventeen" => Some(17),
        "thirty-two" => Some(32),
        "thirty-three" => Some(33),
        _ => None,
    }
}

fn key(load: &str, producer: usize, n: usize) -> String {
    if let Some(size) = group_size(load) {
        return format!("k{}", (n + producer) % size);
    }
    let index = n * 8 + producer;
    match load {
        "sustained" if producer == 0 => format!("k{}", n % 8),
        "sustained" => "hot".to_owned(),
        "uniform" => format!("k{}", (n + producer * 8) % 64),
        "hot" if !index.is_multiple_of(5) => "hot".to_owned(),
        "hot" => format!("k{}", index / 5 % 63),
        _ => format!("k{producer}-{n}"),
    }
}

#[derive(Default)]
struct Deliveries {
    counts: HashMap<String, i64>,
    violations: usize,
    hot: Vec<u64>,
    other: Vec<u64>,
    before_drain: usize,
    last: Option<Instant>,
}

impl Deliveries {
    fn push(&mut self, key: &str, sequence: i64, latency: u64) {
        self.last = Some(Instant::now());
        let count = self.counts.entry(key.to_owned()).or_default();
        *count += 1;
        self.violations += usize::from(sequence != *count);
        if key == "hot" {
            self.hot.push(latency);
        } else {
            if self.hot.len() < PREFILL {
                self.before_drain += 1;
            }
            self.other.push(latency);
        }
    }

    fn valid(&self, expected: &HashMap<String, i64>) -> bool {
        self.violations == 0 && &self.counts == expected
    }
}

#[derive(Clone)]
struct Receiver {
    record: Record,
    deliveries: Option<Arc<Mutex<Deliveries>>>,
}

impl Receiver {
    fn receive(&self, payload: &serde_json::Value) {
        let sent = payload["t"].as_u64().unwrap();
        if let Some(log) = &self.deliveries {
            let latency = micros().saturating_sub(sent);
            log.lock().unwrap().push(
                payload["key"].as_str().unwrap(),
                payload["seq"].as_i64().unwrap(),
                latency,
            );
            self.record.handled_at(0, i64::try_from(latency).unwrap());
        } else {
            self.record.handled(sent);
        }
    }
}

impl Transport for Receiver {
    fn kinds(&self) -> Vec<String> {
        vec!["bench".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        self.receive(&message.payload);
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
    PgmqFifo,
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
            System::PgmqFifo => "pgmq-fifo",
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

impl Load {
    fn repeated(name: &'static str) -> Self {
        Self {
            name,
            producers: 8,
            each: 400,
            pause: Duration::ZERO,
        }
    }

    fn ordered(&self) -> bool {
        matches!(self.name, "uniform" | "hot" | "sustained") || group_size(self.name).is_some()
    }
}

struct Outcome {
    rate: f64,
    p50: f64,
    p99: f64,
    commits: f64,
    wal: f64,
    fsyncs: f64,
}

async fn produce<F, Fut>(load: &Load, db: &Postgres, enqueue: F) -> Instant
where
    F: Fn(PgPool, String) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let started = Instant::now();
    let mut producers = Vec::new();
    for p in 0..load.producers {
        let pool = db.pool().await;
        let enqueue = enqueue.clone();
        let name = load.name;
        let (each, pause) = (load.each, load.pause);
        producers.push(tokio::spawn(async move {
            for n in 0..each {
                enqueue(pool.clone(), key(name, p, n)).await;
                if !pause.is_zero() && (name != "sustained" || n + 1 < each) {
                    tokio::time::sleep(pause).await;
                }
            }
            let last = Instant::now();
            pool.close().await;
            last
        }));
    }
    let mut latest = started;
    for producer in producers {
        latest = latest.max(producer.await.unwrap());
    }
    latest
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
    record: Receiver,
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

fn pgmq_worker(
    pool: PgPool,
    record: Receiver,
    stop: Stop,
    system: System,
) -> tokio::task::JoinHandle<()> {
    let query = match system {
        System::PgmqFifo => {
            "SELECT msg_id, message FROM pgmq.read_grouped_head_with_poll('bench', 30, $1, 1, 100)"
        }
        _ => "SELECT msg_id, message FROM pgmq.read_with_poll('bench', 30, $1, 1, 100)",
    };
    tokio::spawn(async move {
        loop {
            let reading = sqlx::query_as::<_, (i64, serde_json::Value)>(query)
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
                record.receive(message);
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
        System::Pgmq | System::PgmqFifo => vec![WALLET, PGMQ, "SELECT pgmq.create('bench')"],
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
    let prefill = if load.name == "sustained" { PREFILL } else { 0 };
    let expected = prefill + load.producers * load.each;
    let record = Record::new(expected);
    let ordered = load.ordered();
    let receiver = Receiver {
        record: record.clone(),
        deliveries: ordered.then(Default::default),
    };
    let finished = record.done.notified();
    tokio::pin!(finished);
    finished.as_mut().enable();
    let (stopper, stop) = tokio::sync::watch::channel(false);
    let stop = Stop(stop);
    let before = stats(&probe).await;

    let notifier = (system == System::OutlastNotify).then_some(db.pool().await);
    let notifier = notifier.map(outbox::Notifier::new);

    let enqueue = move |pool: PgPool, key: String| {
        let notifier = notifier.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            let payload = if ordered {
                let sequence: i64 = sqlx::query_scalar(
                    "INSERT INTO wallet (id, balance) VALUES ($1, 1) \
                     ON CONFLICT (id) DO UPDATE SET balance = wallet.balance + 1 RETURNING balance",
                )
                .bind(&key)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
                serde_json::json!({ "key": key, "seq": sequence, "t": micros() })
            } else {
                credit(&mut tx, &key).await;
                if system == System::Pgmq {
                    serde_json::json!({ "key": key, "t": micros() })
                } else {
                    serde_json::json!({ "t": micros() })
                }
            };
            match system {
                System::Pgmq => {
                    sqlx::query("SELECT pgmq.send('bench', $1)")
                        .bind(payload)
                        .execute(&mut *tx)
                        .await
                        .unwrap();
                }
                System::PgmqFifo => {
                    sqlx::query("SELECT pgmq.send('bench', $1, $2::jsonb)")
                        .bind(payload)
                        .bind(serde_json::json!({"x-pgmq-group": key}))
                        .execute(&mut *tx)
                        .await
                        .unwrap();
                }
                _ => {
                    outbox::publish(&mut *tx, &key, "bench", &payload)
                        .await
                        .unwrap();
                }
            }
            tx.commit().await.unwrap();
            if let Some(notifier) = &notifier {
                notifier.notify();
            }
        }
    };
    let prefill_started = Instant::now();
    for _ in 0..prefill {
        enqueue(probe.clone(), "hot".to_owned()).await;
    }
    let mut tasks = Vec::new();
    for _ in 0..WORKERS {
        let pool = db.pool().await;
        match system {
            System::Pgmq | System::PgmqFifo => {
                tasks.push(pgmq_worker(pool, receiver.clone(), stop.clone(), system))
            }
            _ => outlast_worker(
                system,
                pool,
                db.pool().await,
                receiver.clone(),
                stop.clone(),
                &mut tasks,
            ),
        }
    }
    let started = if prefill > 0 {
        prefill_started
    } else {
        Instant::now()
    };
    let last_publish = produce(load, &db, enqueue).await;
    let published = started.elapsed();
    if expected == 0 {
        tokio::time::sleep(IDLE).await;
    } else {
        tokio::time::timeout(Duration::from_secs(300), finished)
            .await
            .expect("every message is handled");
    }
    let elapsed = started.elapsed();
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
    if prefill > 0 {
        let query = match system {
            System::PgmqFifo => "SELECT count(*) FROM pgmq.q_bench",
            _ => "SELECT count(*) FROM outlast_outbox",
        };
        let left: i64 = sqlx::query_scalar(query).fetch_one(&probe).await.unwrap();
        assert_eq!(left, 0);
    }
    probe.close().await;

    let mut sorted = record.latencies.lock().unwrap().clone();
    sorted.sort_unstable();
    if sorted.is_empty() {
        sorted.push(0);
    }
    if let Some(log) = &receiver.deliveries {
        let mut log = log.lock().unwrap();
        let mut counts = HashMap::new();
        if prefill > 0 {
            counts.insert("hot".to_owned(), i64::try_from(prefill).unwrap());
        }
        for producer in 0..load.producers {
            for n in 0..load.each {
                *counts.entry(key(load.name, producer, n)).or_default() += 1;
            }
        }
        assert!(
            log.valid(&counts),
            "expected {expected}, got {}, sequence violations {}",
            log.hot.len() + log.other.len(),
            log.violations
        );
        println!(
            "{} {} ordered={} handled/s={:.0} p95 ms={:.1}",
            load.name,
            system.name(),
            expected,
            expected as f64 / elapsed.as_secs_f64(),
            percentile(&sorted, 0.95)
        );
        if !log.hot.is_empty() {
            log.hot.sort_unstable();
            log.other.sort_unstable();
            if prefill > 0 {
                let drain = log.last.unwrap().saturating_duration_since(last_publish);
                let n = log.before_drain;
                println!(
                    "{} probes before initial drain={n}/{} all probes p50 ms={:.1} p95 ms={:.1} p99 ms={:.1} drain after publish ms={:.1}",
                    system.name(),
                    log.other.len(),
                    percentile(&log.other, 0.50),
                    percentile(&log.other, 0.95),
                    percentile(&log.other, 0.99),
                    drain.as_secs_f64() * 1000.0,
                );
            }
            println!(
                "hot p99 ms={:.1} other p99 ms={:.1}",
                percentile(&log.hot, 0.99),
                percentile(&log.other, 0.99)
            );
        }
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
        System::PgmqFifo,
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
        Load::repeated("pair"),
        Load::repeated("eight"),
        Load::repeated("nine"),
        Load::repeated("sixteen"),
        Load::repeated("seventeen"),
        Load::repeated("thirty-two"),
        Load::repeated("thirty-three"),
        Load::repeated("uniform"),
        Load::repeated("hot"),
        Load {
            name: "sustained",
            producers: 4,
            each: 600,
            pause: Duration::from_millis(5),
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
        let ordered = load.ordered();
        let systems: Vec<_> = systems
            .iter()
            .copied()
            .filter(|system| match system {
                System::Pgmq => !ordered,
                System::PgmqFifo => ordered,
                _ => true,
            })
            .collect();
        if systems.is_empty() {
            assert!(only.is_none(), "no selected system supports {}", load.name);
            continue;
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_producer_publishes_to_every_key_in_small_groups() {
        for (load, size) in [
            ("pair", 2),
            ("eight", 8),
            ("nine", 9),
            ("sixteen", 16),
            ("seventeen", 17),
            ("thirty-two", 32),
            ("thirty-three", 33),
        ] {
            assert!(Load::repeated(load).ordered());
            for producer in 0..8 {
                let mut counts = HashMap::new();
                for n in 0..400 {
                    *counts.entry(key(load, producer, n)).or_insert(0) += 1;
                }
                assert_eq!(counts.len(), size);
                assert!(
                    counts
                        .values()
                        .all(|&count| (400 / size..=400_usize.div_ceil(size)).contains(&count))
                );
            }
        }
    }

    #[test]
    fn repeated_keys_are_shared_across_producers() {
        let mut keys = HashMap::new();
        let mut hot = 0;
        for p in 0..8 {
            let mut own = std::collections::HashSet::new();
            for n in 0..400 {
                own.insert(key("uniform", p, n));
                *keys.entry(key("uniform", p, n)).or_insert(0) += 1;
                hot += usize::from(key("hot", p, n) == "hot");
            }
            assert_eq!(own.len(), 64);
        }
        assert_eq!(keys.len(), 64);
        assert!(keys.values().all(|&count| count == 50));
        assert_eq!(hot, 2560);
        assert_eq!(key("burst", 2, 3), "k2-3");
    }

    #[test]
    fn sustained_probes_rotate_independently_of_the_busy_key() {
        for n in 0..600 {
            assert_eq!(key("sustained", 0, n), format!("k{}", n % 8));
            for p in 1..4 {
                assert_eq!(key("sustained", p, n), "hot");
            }
        }
    }

    #[test]
    fn only_probes_received_before_the_last_prefilled_message_count() {
        let mut log = Deliveries::default();
        for n in 1..PREFILL {
            log.push("hot", i64::try_from(n).unwrap(), 0);
        }
        log.push("k0", 1, 13);
        log.push("hot", i64::try_from(PREFILL).unwrap(), 0);
        log.push("k1", 1, 99);
        assert_eq!(&log.other[..log.before_drain], &[13]);
    }

    #[test]
    fn count_alone_cannot_prove_order_or_completeness() {
        let mut log = Deliveries::default();
        log.push("a", 1, 10);
        log.push("b", 1, 20);
        let expected = HashMap::from([("a".to_owned(), 1), ("b".to_owned(), 1)]);
        assert!(log.valid(&expected));
        assert!(!log.valid(&HashMap::from([("a".to_owned(), 2)])));
        assert!(!log.valid(&HashMap::from([("a".to_owned(), 2), ("b".to_owned(), 1)])));
        log.push("a", 1, 30);
        assert!(!log.valid(&HashMap::from([("a".to_owned(), 2), ("b".to_owned(), 1)])));
        let mut reversed = Deliveries::default();
        reversed.push("a", 2, 10);
        reversed.push("a", 1, 20);
        assert!(!reversed.valid(&HashMap::from([("a".to_owned(), 2)])));
    }
}
