use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::outbox::{Backoff, BoxError};
use outlast::sqlite::outbox::{
    Dispatcher, DispatcherConfig, MIGRATIONS, Message, Outcome, Transport, publish,
};
use sqlx::SqlitePool;
use sqlx::sqlite::SqlitePoolOptions;

async fn database() -> SqlitePool {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    for sql in MIGRATIONS {
        sqlx::raw_sql(*sql).execute(&pool).await.unwrap();
    }
    sqlx::raw_sql("CREATE TABLE wallet (id TEXT PRIMARY KEY, balance INTEGER NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    pool
}

fn config(lease: Duration) -> DispatcherConfig {
    DispatcherConfig {
        lease,
        poll_interval: Duration::from_millis(20),
        backoff: Backoff {
            first: Duration::from_millis(50),
            max: Duration::from_millis(200),
        },
        concurrency: 1,
    }
}

#[derive(Clone, Default)]
struct Recorder {
    sending: Arc<Mutex<Vec<String>>>,
    most: Arc<Mutex<usize>>,
    two_of_a_key: Arc<Mutex<bool>>,
    sent: Arc<Mutex<Vec<Message>>>,
    refused: Arc<Mutex<Vec<String>>>,
    takes: Duration,
    panics_on: Option<&'static str>,
}

impl Recorder {
    fn refusing(self, payload: &str) -> Recorder {
        self.refused.lock().unwrap().push(payload.to_owned());
        self
    }

    fn payloads(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|m| m.payload::<String>().unwrap())
            .collect()
    }
}

impl Transport for Recorder {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        {
            let mut sending = self.sending.lock().unwrap();
            if sending.contains(&message.key) {
                *self.two_of_a_key.lock().unwrap() = true;
            }
            sending.push(message.key.clone());
            let mut most = self.most.lock().unwrap();
            *most = (*most).max(sending.len());
        }
        tokio::time::sleep(self.takes).await;
        {
            let mut sending = self.sending.lock().unwrap();
            let at = sending.iter().position(|k| *k == message.key).unwrap();
            sending.remove(at);
        }
        let payload: String = message.payload()?;
        if self.panics_on == Some(payload.as_str()) {
            panic!("transport broke on {payload}");
        }
        if self.refused.lock().unwrap().contains(&payload) {
            return Err(format!("refused {payload}").into());
        }
        self.sent.lock().unwrap().push(message.clone());
        Ok(())
    }
}

async fn left(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM outlast_outbox")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn publishing_commits_and_rolls_back_with_the_callers_transaction() {
    let pool = database().await;

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO wallet VALUES ('w-1', 1)")
        .execute(&mut *tx)
        .await
        .unwrap();
    publish(&mut *tx, "w-1", "note", "kept").await.unwrap();
    tx.commit().await.unwrap();

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE wallet SET balance = 2 WHERE id = 'w-1'")
        .execute(&mut *tx)
        .await
        .unwrap();
    publish(&mut *tx, "w-1", "note", "dropped").await.unwrap();
    tx.rollback().await.unwrap();

    let recorder = Recorder::default();
    let dispatcher = Dispatcher::new(
        pool.clone(),
        recorder.clone(),
        config(Duration::from_secs(30)),
    );
    while dispatcher.run_once().await.unwrap().is_some() {}
    assert_eq!(recorder.payloads(), ["kept"]);
    let balance: i64 = sqlx::query_scalar("SELECT balance FROM wallet")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(balance, 1);
}

#[tokio::test]
async fn a_message_is_sent_with_the_id_it_was_published_with_and_deleted() {
    let pool = database().await;
    let id = publish(&pool, "w-1", "note", "hello").await.unwrap();
    let recorder = Recorder::default();
    let dispatcher = Dispatcher::new(
        pool.clone(),
        recorder.clone(),
        config(Duration::from_secs(30)),
    );

    assert_eq!(
        dispatcher.run_once().await.unwrap(),
        Some(Outcome::Delivered(id))
    );
    assert_eq!(dispatcher.run_once().await.unwrap(), None);
    let sent = recorder.sent.lock().unwrap().clone();
    assert_eq!(
        (sent[0].id, sent[0].key.as_str(), sent[0].attempt),
        (id, "w-1", 1)
    );
    assert_eq!(left(&pool).await, 0);
}

#[tokio::test]
async fn a_failing_message_is_retried_later_and_holds_back_only_its_key() {
    let pool = database().await;
    publish(&pool, "a", "note", "a1").await.unwrap();
    publish(&pool, "b", "note", "b1").await.unwrap();
    publish(&pool, "a", "note", "a2").await.unwrap();
    publish(&pool, "b", "note", "b2").await.unwrap();
    let recorder = Recorder::default().refusing("a1");
    let dispatcher = Dispatcher::new(
        pool.clone(),
        recorder.clone(),
        config(Duration::from_secs(30)),
    );

    let first = dispatcher.run_once().await.unwrap();
    assert!(
        matches!(first, Some(Outcome::Retrying { attempt: 1, retry_in, .. }) if retry_in == Duration::from_millis(50))
    );
    while dispatcher.run_once().await.unwrap().is_some() {}
    assert_eq!(recorder.payloads(), ["b1", "b2"]);

    recorder.refused.lock().unwrap().clear();
    tokio::time::sleep(Duration::from_millis(80)).await;
    while dispatcher.run_once().await.unwrap().is_some() {}
    assert_eq!(recorder.payloads(), ["b1", "b2", "a1", "a2"]);
    assert_eq!(recorder.sent.lock().unwrap()[2].attempt, 2);
}

#[tokio::test]
async fn a_dispatcher_that_finishes_after_its_lease_was_taken_over_is_fenced_and_leaves_the_message_to_the_new_holder()
 {
    let pool = database().await;
    let id = publish(&pool, "w-1", "note", "slow").await.unwrap();
    let slow = |takes| Recorder {
        takes: Duration::from_millis(takes),
        ..Recorder::default()
    };
    let first = Dispatcher::new(pool.clone(), slow(300), config(Duration::from_millis(100)));
    let second = Dispatcher::new(pool.clone(), slow(400), config(Duration::from_secs(30)));

    let first_sending = tokio::spawn(async move { first.run_once().await.unwrap() });
    tokio::time::sleep(Duration::from_millis(150)).await;
    let second_sending = tokio::spawn(async move { second.run_once().await.unwrap() });

    assert_eq!(first_sending.await.unwrap(), Some(Outcome::Fenced(id)));
    assert_eq!(
        left(&pool).await,
        1,
        "the message stays for the dispatcher that holds it"
    );
    assert_eq!(second_sending.await.unwrap(), Some(Outcome::Delivered(id)));
    assert_eq!(left(&pool).await, 0);
}

#[tokio::test]
async fn a_dispatcher_whose_send_fails_after_its_lease_was_taken_over_stores_no_retry() {
    let pool = database().await;
    let id = publish(&pool, "w-1", "note", "slow").await.unwrap();
    let failing = Recorder {
        takes: Duration::from_millis(300),
        ..Recorder::default()
    }
    .refusing("slow");
    let holding = Recorder {
        takes: Duration::from_millis(400),
        ..Recorder::default()
    };
    let first = Dispatcher::new(pool.clone(), failing, config(Duration::from_millis(100)));
    let second = Dispatcher::new(pool.clone(), holding, config(Duration::from_secs(30)));

    let first_sending = tokio::spawn(async move { first.run_once().await.unwrap() });
    tokio::time::sleep(Duration::from_millis(150)).await;
    let second_sending = tokio::spawn(async move { second.run_once().await.unwrap() });

    assert_eq!(first_sending.await.unwrap(), Some(Outcome::Fenced(id)));
    assert_eq!(second_sending.await.unwrap(), Some(Outcome::Delivered(id)));
    assert_eq!(left(&pool).await, 0);
}

#[tokio::test]
async fn a_dispatcher_leaves_unknown_kinds_and_the_rest_of_their_key() {
    let pool = database().await;
    publish(&pool, "a", "unknown", "a1").await.unwrap();
    publish(&pool, "a", "note", "a2").await.unwrap();
    publish(&pool, "b", "note", "b1").await.unwrap();
    let recorder = Recorder::default();
    let dispatcher = Dispatcher::new(
        pool.clone(),
        recorder.clone(),
        config(Duration::from_secs(30)),
    );

    while dispatcher.run_once().await.unwrap().is_some() {}
    assert_eq!(recorder.payloads(), ["b1"]);
    assert_eq!(left(&pool).await, 2);
}

#[tokio::test]
async fn a_running_dispatcher_sends_in_commit_order_per_key_outlives_a_panic_and_stops_on_shutdown()
{
    let pool = database().await;
    let recorder = Recorder {
        panics_on: Some("boom"),
        ..Recorder::default()
    };
    let dispatcher = Dispatcher::new(
        pool.clone(),
        recorder.clone(),
        config(Duration::from_secs(30)),
    );
    let panics = dispatcher.panics();
    let wake = dispatcher.wake();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        dispatcher
            .run(async {
                let _ = stopped.await;
            })
            .await;
    });

    publish(&pool, "p", "note", "boom").await.unwrap();
    for n in 0..20 {
        publish(&pool, &format!("k{}", n % 3), "note", &format!("{n}"))
            .await
            .unwrap();
        wake.wake();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while recorder.payloads().len() < 20 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sent {:?}",
            recorder.payloads()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap();

    for key in 0..3 {
        let of_key: Vec<i32> = recorder
            .payloads()
            .iter()
            .map(|p| p.parse().unwrap())
            .filter(|n| n % 3 == key)
            .collect();
        let mut sorted = of_key.clone();
        sorted.sort_unstable();
        assert_eq!(of_key, sorted);
    }
    assert!(panics.count() >= 1);
    let error: String = sqlx::query_scalar("SELECT last_error FROM outlast_outbox WHERE key = 'p'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        error.starts_with("panicked: transport broke on boom"),
        "{error}"
    );
}

#[tokio::test]
async fn a_running_dispatcher_sends_as_many_at_once_as_its_concurrency_and_one_of_a_key() {
    let pool = database().await;
    for n in 0..24 {
        publish(&pool, &format!("k{}", n % 6), "note", &format!("{n}"))
            .await
            .unwrap();
    }
    let recorder = Recorder {
        takes: Duration::from_millis(30),
        ..Recorder::default()
    };
    let dispatcher = Dispatcher::new(
        pool.clone(),
        recorder.clone(),
        DispatcherConfig {
            concurrency: 4,
            ..config(Duration::from_secs(30))
        },
    );
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        dispatcher
            .run(async {
                let _ = stopped.await;
            })
            .await;
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while recorder.payloads().len() < 24 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(*recorder.most.lock().unwrap(), 4);
    assert!(!*recorder.two_of_a_key.lock().unwrap());
    assert_eq!(left(&pool).await, 0);
}

#[tokio::test]
async fn a_dispatcher_that_is_shut_down_finishes_the_sends_it_started_and_deletes_them() {
    let pool = database().await;
    for n in 0..3 {
        publish(&pool, &format!("k{n}"), "note", &format!("{n}"))
            .await
            .unwrap();
    }
    let recorder = Recorder {
        takes: Duration::from_millis(300),
        ..Recorder::default()
    };
    let dispatcher = Dispatcher::new(
        pool.clone(),
        recorder.clone(),
        DispatcherConfig {
            concurrency: 3,
            ..config(Duration::from_secs(30))
        },
    );
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        dispatcher
            .run(async {
                let _ = stopped.await;
            })
            .await;
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while recorder.sending.lock().unwrap().len() < 3 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), running)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(recorder.payloads().len(), 3);
    assert_eq!(left(&pool).await, 0);
}
