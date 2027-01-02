use std::time::{Duration, Instant};

use kurrentdb::{
    AppendToStreamOptions, Client, ClientSettings, EventData, ReadAllOptions, StreamPosition,
    StreamState, SubscriptionFilter,
};
use outlast::events::{self, Expected, NewEvent, Position, Stream};
use serde_json::json;
use sqlx::PgPool;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

mod delay;
#[path = "../../src/shared.rs"]
mod shared;

use shared::{micros, percentile, start};

const WORKERS: usize = 8;
const EACH: usize = 2000;
const STREAMS_OF_EACH: usize = 50;
const BATCH: usize = 10;
const PAGE: usize = 1000;
const KURRENTDB: &str =
    "26.2@sha256:3be282a8ecab408c73a656acb634e85edfb72e5b0355781aaee94192f168666d";

fn print(part: &str, system: &str, unit: &str, ops: usize, seconds: f64, latencies: &[u64]) {
    let mut sorted = latencies.to_vec();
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
        "{:<13} {:<10} {:>9.0} {:<9} {:>8.2} {:>8.2} {:>8.2}",
        part,
        system,
        ops as f64 / seconds,
        format!("{unit}/s"),
        p50,
        p95,
        p99
    );
}

fn payloads(count: usize, worker: usize, i: usize) -> Vec<serde_json::Value> {
    (0..count)
        .map(|k| json!({"worker": worker, "i": i, "k": k, "sent": micros()}))
        .collect()
}

async fn run<F, Fut>(work: F) -> (f64, Vec<u64>)
where
    F: Fn(usize) -> Fut,
    Fut: Future<Output = Vec<u64>> + Send + 'static,
{
    let began = Instant::now();
    let tasks: Vec<_> = (0..WORKERS).map(|w| tokio::spawn(work(w))).collect();
    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(task.await.unwrap());
    }
    (began.elapsed().as_secs_f64(), latencies)
}

async fn append_outlast(pool: &PgPool, per_append: usize, with_row: bool) -> (f64, Vec<u64>) {
    run(move |w| {
        let pool = pool.clone();
        async move {
            let mut versions = vec![0u64; STREAMS_OF_EACH];
            let mut latencies = Vec::with_capacity(EACH);
            for i in 0..EACH {
                let s = i % STREAMS_OF_EACH;
                let stream = Stream::new("account", format!("{per_append}-{with_row}-{w}-{s}"));
                let expected = match versions[s] {
                    0 => Expected::NoStream,
                    v => Expected::Version(v),
                };
                let batch: Vec<NewEvent> = payloads(per_append, w, i)
                    .iter()
                    .map(|p| NewEvent::new("added", p).unwrap())
                    .collect();
                let began = micros();
                let mut tx = pool.begin().await.unwrap();
                if with_row {
                    sqlx::query("INSERT INTO ledger (amount) VALUES ($1)")
                        .bind(i as i64)
                        .execute(&mut *tx)
                        .await
                        .unwrap();
                }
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

async fn append_kurrent(
    client: &Client,
    pool: &PgPool,
    per_append: usize,
    with_row: bool,
) -> (f64, Vec<u64>) {
    run(move |w| {
        let client = client.clone();
        let pool = pool.clone();
        async move {
            let mut written = vec![0u64; STREAMS_OF_EACH];
            let mut latencies = Vec::with_capacity(EACH);
            for i in 0..EACH {
                let s = i % STREAMS_OF_EACH;
                let stream = format!("account-{per_append}-{with_row}-{w}-{s}");
                let state = match written[s] {
                    0 => StreamState::NoStream,
                    n => StreamState::StreamRevision(n - 1),
                };
                let batch: Vec<EventData> = payloads(per_append, w, i)
                    .iter()
                    .map(|p| EventData::json("added", p).unwrap())
                    .collect();
                let began = micros();
                client
                    .append_to_stream(
                        stream,
                        &AppendToStreamOptions::default().stream_state(state),
                        batch,
                    )
                    .await
                    .unwrap();
                if with_row {
                    sqlx::query("INSERT INTO ledger (amount) VALUES ($1)")
                        .bind(i as i64)
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                latencies.push(micros() - began);
                written[s] += per_append as u64;
            }
            latencies
        }
    })
    .await
}

async fn read_outlast(pool: &PgPool) -> (usize, f64, Vec<u64>) {
    let began = Instant::now();
    let mut after = Position::START;
    let mut read = 0;
    let mut pages = Vec::new();
    loop {
        let t = micros();
        let page = events::read_all(pool, after, PAGE as u32).await.unwrap();
        pages.push(micros() - t);
        let Some(last) = page.last() else { break };
        after = last.position;
        read += page.len();
    }
    (read, began.elapsed().as_secs_f64(), pages)
}

async fn read_kurrent(client: &Client) -> (usize, f64, Vec<u64>) {
    let began = Instant::now();
    let mut from = StreamPosition::Start;
    let mut skip_first = false;
    let mut read = 0;
    let mut pages = Vec::new();
    loop {
        let t = micros();
        let options = ReadAllOptions::default()
            .forwards()
            .position(from)
            .max_count(PAGE + usize::from(skip_first))
            .filter(SubscriptionFilter::on_event_type().exclude_system_events());
        let mut stream = client.read_all(&options).await.unwrap();
        let mut page = 0;
        let mut last = None;
        let mut first = true;
        while let Some(event) = stream.next().await.unwrap() {
            let recorded = event.get_original_event();
            if first && skip_first {
                first = false;
                continue;
            }
            first = false;
            let _: serde_json::Value = serde_json::from_slice(&recorded.data).unwrap();
            last = Some(recorded.position);
            page += 1;
        }
        pages.push(micros() - t);
        let Some(position) = last else { break };
        read += page;
        from = StreamPosition::Position(position);
        skip_first = true;
    }
    (read, began.elapsed().as_secs_f64(), pages)
}

async fn kurrentdb() -> (ContainerAsync<GenericImage>, Client) {
    let (name, tag) = ("docker.kurrent.io/kurrent-latest/kurrentdb", KURRENTDB);
    let container = GenericImage::new(name, tag)
        .with_exposed_port(2113.tcp())
        .with_wait_for(WaitFor::Nothing)
        .with_env_var("KURRENTDB_INSECURE", "true")
        .with_env_var("KURRENTDB_TELEMETRY_OPTOUT", "true")
        .start()
        .await
        .expect("kurrentdb container starts");
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(2113).await.unwrap();
    let settings: ClientSettings = format!("kurrentdb://{host}:{port}?tls=false")
        .parse()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(300);
    let client = loop {
        let client = Client::new(settings.clone()).unwrap();
        let ready = client
            .append_to_stream(
                "warm-up",
                &AppendToStreamOptions::default(),
                EventData::json("ready", &json!({})).unwrap(),
            )
            .await;
        match ready {
            Ok(_) => break client,
            Err(error) if Instant::now() < deadline => {
                eprintln!("waiting for kurrentdb: {error}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(error) => panic!("kurrentdb is not ready: {error}"),
        }
    };
    (container, client)
}

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("delay") {
        return delay::compare().await;
    }
    println!(
        "{WORKERS} workers x {EACH} appends each over {STREAMS_OF_EACH} streams each; latency in ms per append, or per page of {PAGE} for read_all"
    );
    println!(
        "{:<13} {:<10} {:>9} {:<9} {:>8} {:>8} {:>8}",
        "part", "system", "rate", "", "p50", "p95", "p99"
    );
    let db = start(outlast::migrations().iter().map(|m| m.sql), true).await;
    let pool = db.pool().await;
    sqlx::raw_sql("CREATE TABLE ledger (n bigserial PRIMARY KEY, amount bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let (_kurrent, client) = kurrentdb().await;
    let systems = std::env::var("ORDER").unwrap_or_else(|_| "outlast,kurrentdb".to_owned());

    for (part, per_append, with_row) in [
        ("append-1", 1, false),
        ("append-10", BATCH, false),
        ("append-1+row", 1, true),
    ] {
        for system in systems.split(',') {
            let (seconds, latencies) = match system {
                "outlast" => append_outlast(&pool, per_append, with_row).await,
                _ => append_kurrent(&client, &pool, per_append, with_row).await,
            };
            print(part, system, "append", WORKERS * EACH, seconds, &latencies);
        }
    }
    for system in systems.split(',') {
        let (read, seconds, pages) = match system {
            "outlast" => read_outlast(&pool).await,
            _ => read_kurrent(&client).await,
        };
        print("read_all", system, "event", read, seconds, &pages);
    }
    println!(
        "append-1+row also inserts a row into PostgreSQL: outlast in the transaction of the append, kurrentdb after its append, on its own"
    );
}
