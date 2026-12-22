use std::future::pending;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::inbox::{self, Receipt};
use outlast::outbox::{self, Backoff, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::PgPool;
use tokio::sync::{Notify, oneshot};
use uuid::Uuid;

#[derive(Clone)]
struct Receiver {
    pool: PgPool,
    calls: Arc<AtomicUsize>,
    submitted: Arc<Notify>,
    release: Arc<Notify>,
    arrived: Arc<Mutex<Vec<String>>>,
}

impl Receiver {
    fn new(pool: PgPool) -> Self {
        Receiver {
            pool,
            calls: Arc::default(),
            submitted: Arc::default(),
            release: Arc::default(),
            arrived: Arc::default(),
        }
    }

    fn arrived(&self) -> Vec<String> {
        self.arrived.lock().unwrap().clone()
    }

    async fn take(&self, id: Uuid, payload: String) -> Result<(), BoxError> {
        self.arrived.lock().unwrap().push(payload.clone());
        let mut tx = self.pool.begin().await?;
        if inbox::receive(&mut *tx, "notes", id).await? == Receipt::First {
            sqlx::query("INSERT INTO applied (payload) VALUES ($1)")
                .bind(payload)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

impl Transport for Receiver {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let payload: String = message.payload()?;
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            let receiver = self.clone();
            let id = message.id;
            tokio::spawn(async move {
                receiver.release.notified().await;
                receiver.take(id, payload).await.unwrap();
            });
            self.submitted.notify_one();
            return pending().await;
        }
        self.take(message.id, payload).await
    }
}

async fn publish(pool: &PgPool, payload: &str) {
    outbox::publish(pool, "wallet-1", "note", payload)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receiver_that_records_message_ids_applies_a_key_once_and_in_order_when_a_timed_out_send_lands_late()
 {
    let migrations = [outbox::MIGRATIONS, inbox::MIGRATIONS]
        .concat()
        .into_iter()
        .map(|m| m.sql);
    let db = Postgres::start(migrations).await;
    let pool = db.pool().await;
    sqlx::query("CREATE TABLE applied (n bigserial PRIMARY KEY, payload text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    publish(&pool, "1").await;
    publish(&pool, "2").await;
    sqlx::query("UPDATE outlast_outbox SET available_at = now() - interval '1 minute'")
        .execute(&pool)
        .await
        .unwrap();
    let receiver = Receiver::new(pool.clone());
    let dispatcher = Dispatcher::new(db.pool().await, receiver.clone(), {
        let mut changed = DispatcherConfig::default();
        changed.lease = Duration::from_secs(30);
        changed.poll_interval = Duration::from_millis(20);
        changed.backoff = Backoff::new(Duration::from_millis(10), Duration::from_millis(10));
        changed.concurrency = 2;
        changed.send_within = Some(Duration::from_millis(100));
        changed
    });
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        dispatcher
            .run(async {
                stopped.await.ok();
            })
            .await
    });
    within(
        "the first send to reach the receiver",
        receiver.submitted.notified(),
    )
    .await;

    eventually("the dispatcher to send 1 again, then 2", || async {
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outlast_outbox")
            .fetch_one(&pool)
            .await
            .unwrap();
        (receiver.arrived() == ["1", "2"] && left == 0).then_some(())
    })
    .await;
    receiver.release.notify_one();
    eventually("the first send to land", || async {
        (receiver.arrived().len() == 3).then_some(())
    })
    .await;
    stop.send(()).unwrap();
    within("the dispatcher to return", running).await.unwrap();

    let applied: Vec<String> = sqlx::query_scalar("SELECT payload FROM applied ORDER BY n")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(receiver.arrived(), vec!["1", "2", "1"]);
    assert_eq!(applied, vec!["1", "2"]);
}
