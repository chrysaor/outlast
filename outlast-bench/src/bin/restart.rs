use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use outlast::inbox::{self, Receipt};
use outlast::outbox::{
    self, Backoff, BoxError, Dispatcher, DispatcherConfig, Message, Outcome, Transport,
};
use outlast_testkit::Postgres;
use sqlx::{Connection, PgPool};
use tokio::sync::Notify;
use uuid::Uuid;

#[path = "../shared.rs"]
mod shared;

const PRODUCERS: i32 = 8;
const SCHEMA: &str = "CREATE TABLE wallet (id integer PRIMARY KEY, balance bigint NOT NULL);
    CREATE TABLE applied (n bigserial PRIMARY KEY, key text NOT NULL, message_id uuid NOT NULL)";

async fn database() -> Postgres {
    Postgres::start(outlast::migrations().iter().map(|m| m.sql).chain([SCHEMA])).await
}

enum Reply {
    Refuse,
    Lose(Uuid, Arc<Notify>),
    Accept(Uuid),
}

struct Receiver {
    pool: PgPool,
    reply: Reply,
}

impl Transport for Receiver {
    fn kinds(&self) -> Vec<String> {
        vec!["credit".into()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        if matches!(self.reply, Reply::Refuse) {
            return Err("transport refused the send".into());
        }
        let mut tx = self.pool.begin().await?;
        let receipt = inbox::receive(&mut *tx, "wallet", message.id).await?;
        match &self.reply {
            Reply::Lose(id, _) if message.id != *id || message.attempt != 2 => {
                return Err("expected the refused message".into());
            }
            Reply::Accept(id) if message.id == *id => {
                if message.attempt != 3 || receipt != Receipt::AlreadyProcessed {
                    return Err("expected a duplicate after restart".into());
                }
            }
            _ if receipt != Receipt::First => return Err("unexpected duplicate".into()),
            _ => {}
        }
        if receipt == Receipt::First {
            sqlx::query("INSERT INTO applied (key, message_id) VALUES ($1, $2)")
                .bind(&message.key)
                .bind(message.id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        if let Reply::Lose(_, committed) = &self.reply {
            committed.notify_one();
            return std::future::pending().await;
        }
        Ok(())
    }
}

fn worker(pool: &PgPool, reply: Reply) -> Dispatcher<Receiver> {
    let mut config = DispatcherConfig::default();
    config.lease = Duration::from_millis(500);
    config.backoff = Backoff::new(Duration::ZERO, Duration::ZERO);
    Dispatcher::new(
        pool.clone(),
        Receiver {
            pool: pool.clone(),
            reply,
        },
        config,
    )
}

async fn restart(pool: &PgPool, expected: &[(String, Uuid)]) -> Result<Duration, BoxError> {
    let Some(Outcome::Retrying { id, attempt: 1, .. }) =
        worker(pool, Reply::Refuse).run_once().await?
    else {
        return Err("expected one failed send".into());
    };
    let committed = Arc::new(Notify::new());
    let dying = worker(pool, Reply::Lose(id, committed.clone()));
    tokio::select! {
        () = committed.notified() => {}
        _ = dying.run_once() => return Err("expected the reply to be lost".into()),
    }
    drop(dying);
    let start = Instant::now();
    let replacement = worker(pool, Reply::Accept(id));
    let mut recovered = None;
    let mut delivered = Vec::with_capacity(expected.len());
    let mut poll = tokio::time::interval(Duration::from_millis(20));
    loop {
        match replacement.run_once().await? {
            Some(Outcome::Delivered(sent)) => {
                delivered.push(sent);
                if sent == id {
                    recovered = Some(start.elapsed());
                }
            }
            None if outbox::waiting(pool).await?.messages == 0 => break,
            None => {
                poll.tick().await;
            }
            _ => return Err("unexpected dispatch result".into()),
        }
    }
    let keys: std::collections::HashMap<_, _> =
        expected.iter().map(|(key, id)| (*id, key)).collect();
    delivered.sort_by_key(|id| keys[id]);
    assert!(
        delivered.iter().eq(expected.iter().map(|(_, id)| id)),
        "acknowledgements out of order or missing"
    );
    let rows = applied(pool).await?;
    assert_eq!(rows.len(), expected.len());
    assert!(rows == expected, "effects out of order or missing");
    recovered.ok_or_else(|| "replacement missed the interrupted send".into())
}

async fn applied(pool: &PgPool) -> Result<Vec<(String, Uuid)>, sqlx::Error> {
    sqlx::query_as("SELECT key, message_id FROM applied ORDER BY key, n")
        .fetch_all(pool)
        .await
}

async fn run(rows: i32, keys: i32, each: usize) -> Result<(), BoxError> {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query("INSERT INTO wallet SELECT n, 0 FROM generate_series(0, $1) AS n")
        .bind(rows - 1)
        .execute(&pool)
        .await?;
    let expected = Arc::new(Mutex::new(Vec::new()));
    let ready = Arc::new(tokio::sync::Barrier::new(PRODUCERS as usize));
    let mut tasks = tokio::task::JoinSet::new();
    for producer in 0..PRODUCERS {
        let pool = pool.clone();
        let expected = expected.clone();
        let ready = ready.clone();
        tasks.spawn(async move {
            let mut conn = pool.acquire().await?;
            let key = (producer % keys).to_string();
            let mut measurements = Vec::with_capacity(each);
            ready.wait().await;
            for _ in 0..each {
                let start = Instant::now();
                let mut tx = conn.begin().await?;
                let updating = Instant::now();
                let result = sqlx::query("UPDATE wallet SET balance = balance + 1 WHERE id = $1")
                    .bind(producer % rows)
                    .execute(&mut *tx)
                    .await?;
                assert_eq!(result.rows_affected(), 1);
                let publishing = Instant::now();
                let id = outbox::publish(&mut *tx, &key, "credit", &1).await?;
                let published = Instant::now();
                expected.lock().unwrap().push((key.clone(), id));
                tx.commit().await?;
                measurements.push([
                    publishing - updating,
                    published - publishing,
                    start.elapsed(),
                ]);
            }
            Ok::<_, BoxError>(measurements)
        });
    }
    let mut samples = Vec::new();
    while let Some(result) = tasks.join_next().await {
        samples.extend(result??);
    }
    let total: i64 = sqlx::query_scalar("SELECT sum(balance)::bigint FROM wallet")
        .fetch_one(&pool)
        .await?;
    assert_eq!(total, i64::from(PRODUCERS) * each as i64);
    let mut expected = Arc::into_inner(expected).unwrap().into_inner().unwrap();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(expected.len(), total as usize);
    let recovery = restart(&pool, &expected).await?;
    print!(
        "rows={rows} keys={keys} applied={total} recovery_ms={:.1}",
        recovery.as_secs_f64() * 1000.0
    );
    for (i, label) in ["update", "publish", "transaction"].iter().enumerate() {
        let mut times: Vec<_> = samples.iter().map(|t| t[i].as_micros() as u64).collect();
        times.sort_unstable();
        print!(
            " {label}={:.2}/{:.2}/{:.2}",
            shared::percentile(&times, 0.5),
            shared::percentile(&times, 0.95),
            shared::percentile(&times, 0.99)
        );
    }
    println!();
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    println!("Eight producers. Times in ms, p50/p95/p99 per operation.");
    let mut cases = [(1, 1), (PRODUCERS, 1), (PRODUCERS, PRODUCERS)];
    for _ in 0..3 {
        for (rows, keys) in cases {
            tokio::time::timeout(Duration::from_secs(120), run(rows, keys, 40)).await??;
        }
        cases.rotate_left(1);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn separate_wallet_rows_preserve_order_with_shared_or_separate_keys()
    -> Result<(), BoxError> {
        for keys in [1, PRODUCERS] {
            tokio::time::timeout(Duration::from_secs(30), run(PRODUCERS, keys, 4)).await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_lost_reply_after_a_refusal_does_not_apply_the_head_twice() -> Result<(), BoxError> {
        let db = database().await;
        let pool = db.pool().await;
        let mut expected = Vec::new();
        for key in ["a", "a", "b"] {
            let id = outbox::publish(&pool, key, "credit", &1).await?;
            expected.push((key.to_string(), id));
        }
        tokio::time::timeout(Duration::from_secs(20), restart(&pool, &expected)).await??;
        Ok(())
    }
}
