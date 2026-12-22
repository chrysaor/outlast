#![allow(dead_code)]

//! What the benchmarks of outlast-bench share.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use outlast_testkit::Postgres;
use sqlx::PgPool;

pub fn micros() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

#[derive(Clone)]
pub struct Record {
    pub latencies: Arc<Mutex<Vec<u64>>>,
    pub received: Arc<AtomicUsize>,
    pub done: Arc<tokio::sync::Notify>,
    pub expected: usize,
}

impl Record {
    pub fn new(expected: usize) -> Record {
        Record {
            latencies: Arc::new(Mutex::new(Vec::with_capacity(expected))),
            received: Arc::new(AtomicUsize::new(0)),
            done: Arc::new(tokio::sync::Notify::new()),
            expected,
        }
    }

    pub fn handled_at(&self, due: i64, at: i64) {
        self.latencies
            .lock()
            .unwrap()
            .push(u64::try_from(at - due).unwrap_or(0));
        if self.received.fetch_add(1, Ordering::SeqCst) + 1 == self.expected {
            self.done.notify_waiters();
        }
    }

    pub fn handled(&self, sent: u64) {
        self.latencies
            .lock()
            .unwrap()
            .push(micros().saturating_sub(sent));
        if self.received.fetch_add(1, Ordering::SeqCst) + 1 == self.expected {
            self.done.notify_waiters();
        }
    }
}

#[derive(Clone)]
pub struct Stop(pub tokio::sync::watch::Receiver<bool>);

impl Stop {
    pub async fn stopped(mut self) {
        let _ = self.0.wait_for(|stopped| *stopped).await;
    }
}

pub fn percentile(sorted: &[u64], p: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i] as f64 / 1000.0
}

const STATS: &str = "SELECT \
     (SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()), \
     (SELECT wal_bytes::bigint FROM pg_stat_wal), \
     (SELECT sum(fsyncs)::bigint FROM pg_stat_io WHERE object = 'wal')";

pub async fn stats(pool: &PgPool) -> [i64; 3] {
    let (commits, wal, fsyncs): (i64, i64, i64) =
        sqlx::query_as(STATS).fetch_one(pool).await.unwrap();
    [commits, wal, fsyncs]
}

pub fn median(mut values: Vec<f64>) -> (f64, f64, f64) {
    values.sort_by(f64::total_cmp);
    (
        values[values.len() / 2],
        values[0],
        values[values.len() - 1],
    )
}

pub async fn start(
    migrations: impl IntoIterator<Item = &'static str>,
    statements: bool,
) -> Postgres {
    if !statements {
        return Postgres::start(migrations).await;
    }
    let db = Postgres::start_with(
        migrations,
        &[
            ("shared_preload_libraries", "pg_stat_statements"),
            ("pg_stat_statements.track", "all"),
            ("pg_stat_statements.track_planning", "on"),
        ],
    )
    .await;
    sqlx::query("CREATE EXTENSION pg_stat_statements")
        .execute(&db.pool().await)
        .await
        .unwrap();
    db
}

pub async fn reset_statements(pool: &PgPool) {
    sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(pool)
        .await
        .unwrap();
}

pub type StatementRow = (bool, i64, f64, f64, f64, i64, i64, String);

pub async fn print_statements(pool: &PgPool, system: &str, unit: &str, count: usize) {
    let rows: Vec<StatementRow> = sqlx::query_as(
        "SELECT toplevel, calls, total_exec_time + total_plan_time, \
                (total_exec_time + total_plan_time) / calls, total_plan_time / calls, rows, \
                shared_blks_hit + shared_blks_read, regexp_replace(query, '\\s+', ' ', 'g') \
         FROM pg_stat_statements \
         WHERE calls > 0 AND query NOT LIKE '%pg_stat_statements%' AND query NOT LIKE '%pg_stat_database%' \
           AND query NOT LIKE '%pg_stat_wal%' AND query NOT LIKE '%pg_stat_io%' \
         ORDER BY total_exec_time + total_plan_time DESC LIMIT 12",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let all: f64 = sqlx::query_scalar(
        "SELECT coalesce(sum(total_exec_time + total_plan_time), 0)::float8 FROM pg_stat_statements \
         WHERE toplevel AND query NOT LIKE '%pg_stat_statements%'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    println!(
        "-- {} statements: top level {:.0} ms in all, {:.3} ms per {}",
        system,
        all,
        all / count as f64,
        unit
    );
    println!("   top   calls    total ms  mean ms  plan ms  rows/call  blks/call  query");
    for (top, calls, total, mean, plan, rows, blocks, query) in rows {
        let query: String = query.chars().take(110).collect();
        println!(
            "   {:<4} {:>7} {:>10.1} {:>8.3} {:>8.3} {:>9.1} {:>10.1}  {}",
            if top { "yes" } else { "no" },
            calls,
            total,
            mean,
            plan,
            rows as f64 / calls as f64,
            blocks as f64 / calls as f64,
            query
        );
    }
}
