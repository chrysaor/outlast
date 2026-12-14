#![allow(dead_code)]

//! What the benchmarks of outlast-bench share.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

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
