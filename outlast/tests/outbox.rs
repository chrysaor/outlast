use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::outbox::{
    Backoff, BoxError, Dispatcher, DispatcherConfig, MIGRATIONS, Message, Outcome, Transport,
    cancel, late, publish, waiting,
};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use uuid::Uuid;

async fn database() -> Postgres {
    Postgres::start_with(
        MIGRATIONS.iter().map(|m| m.sql),
        &[("track_commit_timestamp", "on")],
    )
    .await
}

#[derive(Clone)]
struct Wire {
    label: &'static str,
    kinds: Vec<String>,
    sent: Arc<Mutex<Vec<(String, &'static str)>>>,
    failures: Arc<Mutex<HashMap<String, u32>>>,
    panics: Arc<Mutex<HashMap<String, u32>>>,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
}

impl Wire {
    fn new(label: &'static str) -> Wire {
        Wire {
            label,
            kinds: vec!["note".to_owned()],
            sent: Arc::default(),
            failures: Arc::default(),
            panics: Arc::default(),
            entered: Arc::default(),
            release: None,
        }
    }

    fn sharing(&self, label: &'static str) -> Wire {
        Wire {
            label,
            entered: Arc::default(),
            release: None,
            ..self.clone()
        }
    }

    fn held_until(mut self, release: &Arc<Notify>) -> Wire {
        self.release = Some(release.clone());
        self
    }

    fn failing(self, payload: &str, times: u32) -> Wire {
        self.failures
            .lock()
            .unwrap()
            .insert(payload.to_owned(), times);
        self
    }

    fn panicking(self, payload: &str, times: u32) -> Wire {
        self.panics
            .lock()
            .unwrap()
            .insert(payload.to_owned(), times);
        self
    }

    fn knowing(mut self, kinds: &[&str]) -> Wire {
        self.kinds = kinds.iter().map(|k| (*k).to_owned()).collect();
        self
    }

    fn payloads(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .map(|(p, _)| p.clone())
            .collect()
    }
}

impl Transport for Wire {
    fn kinds(&self) -> Vec<String> {
        self.kinds.clone()
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let payload: String = message.payload()?;
        self.entered.notify_one();
        if let Some(release) = &self.release {
            release.notified().await;
        }
        if let Some(left) = self
            .failures
            .lock()
            .unwrap()
            .get_mut(&payload)
            .filter(|n| **n > 0)
        {
            *left -= 1;
            return Err("the broker refused".into());
        }
        let panics = self
            .panics
            .lock()
            .unwrap()
            .get_mut(&payload)
            .filter(|n| **n > 0)
            .map(|left| *left -= 1)
            .is_some();
        assert!(!panics, "the transport panicked on {payload}");
        self.sent.lock().unwrap().push((payload, self.label));
        Ok(())
    }
}

fn config(lease: Duration) -> DispatcherConfig {
    {
        let mut changed = DispatcherConfig::default();
        changed.lease = lease;
        changed.poll_interval = Duration::from_millis(20);
        changed.backoff = Backoff::new(Duration::from_secs(10), Duration::from_secs(60));
        changed.concurrency = 1;
        changed
    }
}

async fn drain<T: Transport>(dispatcher: &Dispatcher<T>) -> Vec<Outcome> {
    let mut outcomes = Vec::new();
    while let Some(outcome) = dispatcher.run_once().await.unwrap() {
        outcomes.push(outcome);
    }
    outcomes
}

async fn end_leases(pool: &PgPool) {
    sqlx::query("UPDATE outlast_outbox SET lease_until = now() - interval '1 minute' WHERE lease_until IS NOT NULL")
        .execute(pool)
        .await
        .unwrap();
}

async fn takes_over<T: Transport>(dispatcher: &Dispatcher<T>) -> Outcome {
    eventually("another dispatcher to take the message over", || async {
        dispatcher.run_once().await.unwrap()
    })
    .await
}

async fn make_available(pool: &PgPool) {
    sqlx::query("UPDATE outlast_outbox SET available_at = now() - interval '1 minute'")
        .execute(pool)
        .await
        .unwrap();
}

async fn left_in_outbox(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM outlast_outbox")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dispatchers_racing_for_the_same_messages_send_each_once_and_in_order_per_key() {
    let db = database().await;
    let pool = db.pool().await;
    for n in 0..6 {
        for key in 0..10 {
            publish(&pool, &format!("key-{key}"), "note", &format!("{key}:{n}"))
                .await
                .unwrap();
        }
    }
    make_available(&pool).await;
    let wire = Wire::new("any");
    let mut dispatchers = JoinSet::new();
    for _ in 0..6 {
        let dispatcher = Dispatcher::new(
            db.pool().await,
            wire.clone(),
            config(Duration::from_secs(30)),
        );
        dispatchers.spawn(async move { drain(&dispatcher).await });
    }

    let mut joined = Vec::new();
    while let Some(drained) = dispatchers.join_next().await {
        joined.push(drained);
    }
    let outcomes: Vec<Outcome> = joined.into_iter().flat_map(Result::unwrap).collect();

    assert_eq!(outcomes.len(), 60);
    assert!(outcomes.iter().all(|o| matches!(o, Outcome::Delivered(_))));
    let sent = wire.payloads();
    assert_eq!(sent.len(), 60);
    for key in 0..10 {
        let of_key: Vec<&String> = sent
            .iter()
            .filter(|p| p.starts_with(&format!("{key}:")))
            .collect();
        let expected: Vec<String> = (0..6).map(|n| format!("{key}:{n}")).collect();
        assert_eq!(of_key, expected.iter().collect::<Vec<_>>());
    }
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_whose_dispatcher_died_while_sending_it_is_sent_by_another_after_the_lease() {
    let db = database().await;
    let pool = db.pool().await;
    let id = publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    make_available(&pool).await;
    let never = Arc::new(Notify::new());
    let dying = Wire::new("dying").held_until(&never);
    let entered = dying.entered.clone();
    let heir = Wire::new("heir");
    let lease = Duration::from_secs(60);
    let dispatcher_a = Dispatcher::new(db.pool().await, dying, config(lease));
    let dispatcher_b = Dispatcher::new(db.pool().await, heir.clone(), config(lease));
    let running = tokio::spawn(async move { dispatcher_a.run_once().await });
    within("the dispatcher to start sending", entered.notified()).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());

    let before_the_lease_ends = dispatcher_b.run_once().await.unwrap();
    assert_eq!(before_the_lease_ends, None);
    end_leases(&pool).await;
    let outcome = dispatcher_b.run_once().await.unwrap();

    assert_eq!(outcome, Some(Outcome::Delivered(id)));
    assert_eq!(
        *heir.sent.lock().unwrap(),
        vec![("charged".to_owned(), "heir")]
    );
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_that_finishes_after_its_lease_was_taken_over_is_rejected() {
    let db = database().await;
    let pool = db.pool().await;
    let id = publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    make_available(&pool).await;
    let release_a = Arc::new(Notify::new());
    let release_b = Arc::new(Notify::new());
    let slow = Wire::new("slow").held_until(&release_a);
    let heir = slow.sharing("heir").held_until(&release_b);
    let (entered_a, entered_b) = (slow.entered.clone(), heir.entered.clone());
    let lease = Duration::from_millis(300);
    let dispatcher_a = Dispatcher::new(db.pool().await, slow, config(lease));
    let dispatcher_b = Dispatcher::new(db.pool().await, heir.clone(), config(lease));
    let running_a = tokio::spawn(async move { dispatcher_a.run_once().await });
    within(
        "the first dispatcher to start sending",
        entered_a.notified(),
    )
    .await;
    let running_b = tokio::spawn(async move { takes_over(&dispatcher_b).await });
    within("the heir to start sending", entered_b.notified()).await;

    release_a.notify_one();
    let late = running_a.await;
    let left_while_the_heir_sends = left_in_outbox(&pool).await;
    release_b.notify_one();
    let heir_outcome = running_b.await;

    let (late, heir_outcome) = (late.unwrap().unwrap(), heir_outcome.unwrap());
    assert_eq!(late, Some(Outcome::Fenced(id)));
    assert_eq!(left_while_the_heir_sends, 1);
    assert_eq!(heir_outcome, Outcome::Delivered(id));
    assert_eq!(
        *heir.sent.lock().unwrap(),
        vec![
            ("charged".to_owned(), "slow"),
            ("charged".to_owned(), "heir")
        ]
    );
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_whose_send_outlives_its_lease_sends_its_message_after_later_ones_of_its_key()
{
    let db = database().await;
    let pool = db.pool().await;
    let first = publish(&pool, "wallet-1", "note", "1").await.unwrap();
    let second = publish(&pool, "wallet-1", "note", "2").await.unwrap();
    make_available(&pool).await;
    let release = Arc::new(Notify::new());
    let slow = Wire::new("slow").held_until(&release);
    let heir = slow.sharing("heir");
    let entered = slow.entered.clone();
    let lease = Duration::from_secs(60);
    let dispatcher_a = Dispatcher::new(db.pool().await, slow, config(lease));
    let dispatcher_b = Dispatcher::new(db.pool().await, heir.clone(), config(lease));
    let running_a = tokio::spawn(async move { dispatcher_a.run_once().await });
    within("the first dispatcher to start sending", entered.notified()).await;

    end_leases(&pool).await;
    let heir_outcomes = drain(&dispatcher_b).await;
    release.notify_one();
    let late = running_a.await.unwrap().unwrap();

    assert_eq!(
        heir_outcomes,
        vec![Outcome::Delivered(first), Outcome::Delivered(second)]
    );
    assert_eq!(late, Some(Outcome::Fenced(first)));
    assert_eq!(
        *heir.sent.lock().unwrap(),
        vec![
            ("1".to_owned(), "heir"),
            ("2".to_owned(), "heir"),
            ("1".to_owned(), "slow")
        ]
    );
    assert_eq!(left_in_outbox(&pool).await, 0);
}

async fn row_of(pool: &PgPool, id: Uuid) -> (Option<Uuid>, Option<f64>, f64, Option<String>, i32) {
    sqlx::query_as(
        "SELECT lease_token, extract(epoch FROM lease_until)::float8, \
         extract(epoch FROM available_at)::float8, last_error, attempts \
         FROM outlast_outbox WHERE message_id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_whose_send_failed_after_its_lease_was_taken_over_changes_nothing() {
    let db = database().await;
    let pool = db.pool().await;
    let id = publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    make_available(&pool).await;
    let (release_a, release_b) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let slow = Wire::new("slow")
        .held_until(&release_a)
        .failing("charged", 1);
    let heir = Wire::new("heir").held_until(&release_b);
    let (entered_a, entered_b) = (slow.entered.clone(), heir.entered.clone());
    let lease = Duration::from_secs(60);
    let dispatcher_a = Dispatcher::new(db.pool().await, slow.clone(), config(lease));
    let dispatcher_b = Dispatcher::new(db.pool().await, heir.clone(), config(lease));
    let running_a = tokio::spawn(async move { dispatcher_a.run_once().await });
    within(
        "the first dispatcher to start sending",
        entered_a.notified(),
    )
    .await;
    end_leases(&pool).await;
    let running_b = tokio::spawn(async move { takes_over(&dispatcher_b).await });
    within("the heir to start sending", entered_b.notified()).await;
    let taken_over = row_of(&pool, id).await;

    release_a.notify_one();
    let late = running_a.await.unwrap().unwrap();
    let after_the_late_failure = row_of(&pool, id).await;
    release_b.notify_one();
    let heir_outcome = running_b.await.unwrap();

    assert_eq!(late, Some(Outcome::Fenced(id)));
    assert!(taken_over.0.is_some());
    assert_eq!(after_the_late_failure, taken_over);
    assert_eq!(heir_outcome, Outcome::Delivered(id));
    assert!(slow.payloads().is_empty());
    assert_eq!(heir.payloads(), vec!["charged".to_owned()]);
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_message_is_retried_with_growing_delays_and_holds_back_the_rest_of_its_key() {
    let db = database().await;
    let pool = db.pool().await;
    let a1 = publish(&pool, "a", "note", "a1").await.unwrap();
    publish(&pool, "a", "note", "a2").await.unwrap();
    let b1 = publish(&pool, "b", "note", "b1").await.unwrap();
    publish(&pool, "a", "note", "a3").await.unwrap();
    make_available(&pool).await;
    let wire = Wire::new("wire").failing("a1", 2);
    let dispatcher = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(30)),
    );
    let other = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(30)),
    );

    let first = dispatcher.run_once().await.unwrap();
    let waits: f64 = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM available_at - pg_xact_commit_timestamp(xmin))::float8 FROM outlast_outbox WHERE message_id = $1",
    )
    .bind(a1)
    .fetch_one(&pool)
    .await
    .unwrap();
    let unblocked = drain(&dispatcher).await;
    let held_back_for_another = drain(&other).await;
    make_available(&pool).await;
    let second = dispatcher.run_once().await.unwrap();
    let still_held_back = drain(&other).await;
    make_available(&pool).await;
    let rest = drain(&dispatcher).await;

    assert_eq!(
        first,
        Some(Outcome::Retrying {
            id: a1,
            attempt: 1,
            retry_in: Duration::from_secs(10)
        })
    );
    assert!(
        waits > 5.0 && waits <= 10.0,
        "the first retry waits {waits}s"
    );
    assert_eq!(unblocked, vec![Outcome::Delivered(b1)]);
    assert!(held_back_for_another.is_empty());
    assert_eq!(
        second,
        Some(Outcome::Retrying {
            id: a1,
            attempt: 2,
            retry_in: Duration::from_secs(20)
        })
    );
    assert!(still_held_back.is_empty());
    assert_eq!(rest.len(), 3);
    assert_eq!(wire.payloads(), vec!["b1", "a1", "a2", "a3"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publishing_commits_and_rolls_back_with_the_callers_transaction() {
    let db = database().await;
    let pool = db.pool().await;
    let wire = Wire::new("wire");
    let dispatcher = Dispatcher::new(pool.clone(), wire.clone(), config(Duration::from_secs(30)));

    let mut tx = pool.begin().await.unwrap();
    publish(&mut *tx, "wallet-1", "note", "rolled back")
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let kept = publish(&mut *tx, "wallet-1", "note", "kept").await.unwrap();
    tx.commit().await.unwrap();
    make_available(&pool).await;

    assert_eq!(drain(&dispatcher).await, vec![Outcome::Delivered(kept)]);
    assert_eq!(wire.payloads(), vec!["kept"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_of_one_key_from_concurrent_transactions_are_sent_in_commit_order() {
    let db = database().await;
    let pool = db.pool().await;
    let wire = Wire::new("wire");
    let dispatcher = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(30)),
    );
    let mut first = pool.begin().await.unwrap();
    publish(&mut *first, "wallet-1", "note", "first")
        .await
        .unwrap();
    let publisher = pool.clone();
    let second = tokio::spawn(async move {
        let mut tx = publisher.begin().await.unwrap();
        publish(&mut *tx, "wallet-1", "note", "second")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    });
    eventually("the second publisher to wait for the key", || async {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        waiting.then_some(())
    })
    .await;

    let while_the_first_is_open = dispatcher.run_once().await;
    let committed = first.commit().await;
    let published = second.await;
    committed.unwrap();
    published.unwrap();
    make_available(&pool).await;
    let outcomes = drain(&dispatcher).await;

    assert_eq!(while_the_first_is_open.unwrap(), None);
    assert_eq!(outcomes.len(), 2);
    assert_eq!(wire.payloads(), vec!["first", "second"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_leaves_unknown_kinds_and_the_rest_of_their_key_to_a_newer_dispatcher() {
    let db = database().await;
    let pool = db.pool().await;
    let refund = publish(&pool, "wallet-1", "refund", "refunded")
        .await
        .unwrap();
    let behind = publish(&pool, "wallet-1", "note", "after the refund")
        .await
        .unwrap();
    let other_key = publish(&pool, "wallet-2", "note", "charged").await.unwrap();
    make_available(&pool).await;
    let old = Dispatcher::new(
        db.pool().await,
        Wire::new("old"),
        config(Duration::from_secs(30)),
    );
    let new_wire = Wire::new("new").knowing(&["note", "refund"]);
    let new = Dispatcher::new(
        db.pool().await,
        new_wire.clone(),
        config(Duration::from_secs(30)),
    );

    let old_sends = drain(&old).await;
    let untouched: (i32, bool) = sqlx::query_as(
        "SELECT attempts, lease_token IS NULL FROM outlast_outbox WHERE message_id = $1",
    )
    .bind(refund)
    .fetch_one(&pool)
    .await
    .unwrap();
    let new_sends = drain(&new).await;

    assert_eq!(old_sends, vec![Outcome::Delivered(other_key)]);
    assert_eq!(untouched, (0, true));
    assert_eq!(
        new_sends,
        vec![Outcome::Delivered(refund), Outcome::Delivered(behind)]
    );
    assert_eq!(new_wire.payloads(), vec!["refunded", "after the refund"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_dispatcher_sends_what_is_published_until_it_is_shut_down() {
    let db = database().await;
    let pool = db.pool().await;
    let wire = Wire::new("wire");
    let dispatcher = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(30)),
    );
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        dispatcher
            .run(async {
                let _ = stopped.await;
            })
            .await
    });

    publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    eventually("the running dispatcher to send the message", || async {
        (!wire.payloads().is_empty()).then_some(())
    })
    .await;
    let stopped = stop.send(());
    let ran = running.await;
    stopped.unwrap();
    ran.unwrap();
    publish(&pool, "wallet-1", "note", "after the shutdown")
        .await
        .unwrap();

    assert_eq!(wire.payloads(), vec!["charged"]);
    assert_eq!(left_in_outbox(&pool).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_that_keeps_failing_waits_since_it_was_published_however_often_it_is_retried() {
    let db = database().await;
    let pool = db.pool().await;
    let empty = waiting(&pool).await.unwrap();
    publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    publish(&pool, "wallet-2", "note", "charged").await.unwrap();
    sqlx::query("UPDATE outlast_outbox SET published_at = now() - interval '90 seconds' WHERE key = 'wallet-1'")
        .execute(&pool)
        .await
        .unwrap();
    let failing = Wire::new("failing").failing("charged", 1);
    let dispatcher = Dispatcher::new(db.pool().await, failing, config(Duration::from_secs(30)));

    let retried = dispatcher.run_once().await.unwrap();
    let held = waiting(&pool).await.unwrap();

    assert_eq!((empty.messages, empty.oldest), (0, None));
    assert!(
        matches!(retried, Some(Outcome::Retrying { .. })),
        "{retried:?}"
    );
    assert_eq!(held.messages, 2);
    let oldest = held.oldest.unwrap();
    assert!(
        oldest >= Duration::from_secs(80) && oldest < Duration::from_secs(120),
        "{oldest:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_lists_the_messages_published_longer_ago_than_an_age_oldest_first_and_no_more_than_the_limit()
 {
    let db = database().await;
    let pool = db.pool().await;
    let oldest = publish(&pool, "wallet-3", "note", "wallet-3")
        .await
        .unwrap();
    let failing = Wire::new("failing").failing("wallet-3", 1);
    let dispatcher = Dispatcher::new(db.pool().await, failing, config(Duration::from_secs(30)));
    let retried = dispatcher.run_once().await.unwrap();
    publish(&pool, "wallet-1", "note", "wallet-1")
        .await
        .unwrap();
    publish(&pool, "wallet-2", "note", "wallet-2")
        .await
        .unwrap();
    for (key, seconds) in [("wallet-1", 30.0), ("wallet-2", 200.0), ("wallet-3", 300.0)] {
        sqlx::query(
            "UPDATE outlast_outbox SET published_at = now() - make_interval(secs => $2) \
             WHERE key = $1",
        )
        .bind(key)
        .bind(seconds)
        .execute(&pool)
        .await
        .unwrap();
    }

    let listed = late(&pool, Duration::from_secs(60), 10).await.unwrap();
    let one = late(&pool, Duration::from_secs(60), 1).await.unwrap();

    assert!(
        matches!(retried, Some(Outcome::Retrying { .. })),
        "{retried:?}"
    );
    let waited: Vec<Duration> = listed.iter().map(|message| message.waited).collect();
    assert!(
        waited[0] >= Duration::from_secs(290)
            && waited[0] < Duration::from_secs(330)
            && waited[1] >= Duration::from_secs(190),
        "{waited:?}"
    );
    assert_eq!(
        listed
            .into_iter()
            .map(|message| (
                message.key,
                message.kind,
                message.payload,
                message.attempts,
                message.last_error
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                "wallet-3".to_owned(),
                "note".to_owned(),
                serde_json::json!("wallet-3"),
                1,
                Some("the broker refused".to_owned())
            ),
            (
                "wallet-2".to_owned(),
                "note".to_owned(),
                serde_json::json!("wallet-2"),
                0,
                None
            ),
        ]
    );
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].id, oldest);
}

#[derive(Clone, Default)]
struct RefusingOnce {
    seen: Arc<Mutex<Vec<(Uuid, u32)>>>,
}

impl Transport for RefusingOnce {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let mut seen = self.seen.lock().unwrap();
        seen.push((message.id, message.attempt));
        if seen.len() == 1 {
            return Err("the broker refused".into());
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_carries_the_id_it_was_published_with_on_every_attempt() {
    let db = database().await;
    let pool = db.pool().await;
    let id = publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    let wire = RefusingOnce::default();
    let dispatcher = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(30)),
    );

    let refused = dispatcher.run_once().await.unwrap();
    make_available(&pool).await;
    let delivered = dispatcher.run_once().await.unwrap();

    assert!(
        matches!(refused, Some(Outcome::Retrying { .. })),
        "{refused:?}"
    );
    assert_eq!(delivered, Some(Outcome::Delivered(id)));
    assert_eq!(*wire.seen.lock().unwrap(), vec![(id, 1), (id, 2)]);
}

async fn retry_of(pool: &PgPool, payload: &str) -> Option<(i32, bool, f64, Option<String>)> {
    sqlx::query_as(
        "SELECT attempts, lease_token IS NULL AND lease_until IS NULL, \
                extract(epoch FROM available_at - pg_xact_commit_timestamp(xmin))::float8, last_error \
         FROM outlast_outbox WHERE payload #>> '{}' = $1 AND last_error IS NOT NULL",
    )
    .bind(payload)
    .fetch_optional(pool)
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transport_that_panics_is_retried_like_one_that_failed_and_the_dispatcher_goes_on() {
    let db = database().await;
    let pool = db.pool().await;
    let wire = Wire::new("wire").panicking("poison", 1);
    let dispatcher = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(3600)),
    );
    let panics = dispatcher.panics();
    publish(&pool, "wallet-1", "note", "poison").await.unwrap();
    publish(&pool, "wallet-1", "note", "after").await.unwrap();
    publish(&pool, "wallet-2", "note", "other").await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        dispatcher
            .run(async {
                let _ = stopped.await;
            })
            .await
    });

    eventually("the dispatcher to send the other key", || async {
        (wire.payloads() == ["other"]).then_some(())
    })
    .await;
    let (attempts, released, retry_in, error) =
        eventually("the retry of the message to be stored", || async {
            retry_of(&pool, "poison").await
        })
        .await;
    make_available(&pool).await;
    eventually("the dispatcher to send the key of the panic", || async {
        (wire.payloads().len() == 3).then_some(())
    })
    .await;
    let stopped = stop.send(());
    let ran = running.await;

    stopped.unwrap();
    ran.unwrap();
    assert_eq!(attempts, 1);
    assert!(released, "the lease was kept");
    assert!((8.0..=10.0).contains(&retry_in), "retry in {retry_in}");
    assert_eq!(
        error.as_deref(),
        Some("panicked: the transport panicked on poison")
    );
    assert_eq!(panics.count(), 1);
    assert_eq!(wire.payloads(), vec!["other", "poison", "after"]);
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_message_is_never_sent_and_the_rest_of_its_key_goes_on() {
    let db = database().await;
    let pool = db.pool().await;
    let a1 = publish(&pool, "a", "note", "a1").await.unwrap();
    let a2 = publish(&pool, "a", "note", "a2").await.unwrap();
    make_available(&pool).await;
    let wire = Wire::new("wire").failing("a1", u32::MAX);
    let dispatcher = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(30)),
    );
    let failed = dispatcher.run_once().await.unwrap();
    let held_back = drain(&dispatcher).await;

    let cancelled = cancel(&pool, a1).await.unwrap();
    let a_second_time = cancel(&pool, a1).await.unwrap();
    let one_that_is_gone = cancel(&pool, Uuid::new_v4()).await.unwrap();
    let rest = drain(&dispatcher).await;

    assert!(matches!(failed, Some(Outcome::Retrying { id, .. }) if id == a1));
    assert!(held_back.is_empty());
    assert!(cancelled);
    assert!(!a_second_time);
    assert!(!one_that_is_gone);
    assert_eq!(rest, vec![Outcome::Delivered(a2)]);
    assert_eq!(wire.payloads(), vec!["a2"]);
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_that_a_dispatcher_is_sending_is_not_cancelled() {
    let db = database().await;
    let pool = db.pool().await;
    let a1 = publish(&pool, "a", "note", "a1").await.unwrap();
    make_available(&pool).await;
    let release = Arc::new(Notify::new());
    let wire = Wire::new("wire").held_until(&release);
    let entered = wire.entered.clone();
    let dispatcher = Dispatcher::new(
        db.pool().await,
        wire.clone(),
        config(Duration::from_secs(30)),
    );
    let sending = tokio::spawn(async move { dispatcher.run_once().await });
    within("the dispatcher to start sending", entered.notified()).await;

    let cancelled = cancel(&pool, a1).await.unwrap();
    release.notify_one();
    let sent = sending.await.unwrap().unwrap();

    assert!(!cancelled);
    assert_eq!(sent, Some(Outcome::Delivered(a1)));
    assert_eq!(wire.payloads(), vec!["a1"]);
}

#[derive(Clone, Default)]
struct Lanes {
    takes: Duration,
    sending: Arc<Mutex<HashMap<String, usize>>>,
    most: Arc<AtomicUsize>,
    most_of_a_key: Arc<AtomicUsize>,
    refused: Arc<Mutex<HashSet<String>>>,
    sent: Arc<Mutex<Vec<String>>>,
}

impl Lanes {
    fn taking(takes: Duration) -> Lanes {
        Lanes {
            takes,
            ..Lanes::default()
        }
    }

    fn refusing(self, payload: &str) -> Lanes {
        self.refused.lock().unwrap().insert(payload.to_owned());
        self
    }

    fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }

    fn most(&self) -> usize {
        self.most.load(Ordering::SeqCst)
    }

    fn most_of_a_key(&self) -> usize {
        self.most_of_a_key.load(Ordering::SeqCst)
    }
}

impl Transport for Lanes {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let payload: String = message.payload()?;
        {
            let mut sending = self.sending.lock().unwrap();
            let of_key = sending.entry(message.key.clone()).or_default();
            *of_key += 1;
            self.most_of_a_key.fetch_max(*of_key, Ordering::SeqCst);
            let all = sending.values().sum();
            self.most.fetch_max(all, Ordering::SeqCst);
        }
        tokio::time::sleep(self.takes).await;
        *self.sending.lock().unwrap().get_mut(&message.key).unwrap() -= 1;
        if self.refused.lock().unwrap().contains(&payload) {
            return Err("the broker refused".into());
        }
        self.sent.lock().unwrap().push(payload);
        Ok(())
    }
}

fn sending_at_once(concurrency: usize, poll_interval: Duration) -> DispatcherConfig {
    {
        let mut changed = config(Duration::from_secs(30));
        changed.poll_interval = poll_interval;
        changed.concurrency = concurrency;
        changed
    }
}

struct Running {
    stop: tokio::sync::oneshot::Sender<()>,
    ran: tokio::task::JoinHandle<()>,
}

impl Running {
    fn start<T: Transport + 'static>(dispatcher: Dispatcher<T>) -> Running {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let ran = tokio::spawn(async move {
            dispatcher
                .run(async {
                    let _ = stopped.await;
                })
                .await
        });
        Running { stop, ran }
    }

    async fn shut_down(self) {
        self.stop.send(()).unwrap();
        within("the dispatcher to shut down", self.ran)
            .await
            .unwrap();
    }
}

async fn publish_each(pool: &PgPool, keys: usize, of_each: usize) {
    for n in 0..of_each {
        for key in 0..keys {
            publish(pool, &format!("key-{key}"), "note", &format!("{key}:{n}"))
                .await
                .unwrap();
        }
    }
}

fn assert_in_order_per_key(sent: &[String], keys: usize, of_each: usize) {
    assert_eq!(sent.len(), keys * of_each);
    for key in 0..keys {
        let of_key: Vec<&String> = sent
            .iter()
            .filter(|p| p.starts_with(&format!("{key}:")))
            .collect();
        let expected: Vec<String> = (0..of_each).map(|n| format!("{key}:{n}")).collect();
        assert_eq!(of_key, expected.iter().collect::<Vec<_>>());
    }
}

async fn transactions_so_far(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_dispatcher_sends_as_many_messages_at_once_as_its_concurrency_and_one_of_a_key() {
    let db = database().await;
    let pool = db.pool().await;
    publish_each(&pool, 6, 3).await;
    let lanes = Lanes::taking(Duration::from_millis(30));
    let running = Running::start(Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(4, Duration::from_millis(20)),
    ));

    eventually("every message to be sent", || async {
        (lanes.sent().len() == 18).then_some(())
    })
    .await;
    running.shut_down().await;

    assert_eq!(lanes.most(), 4);
    assert_eq!(lanes.most_of_a_key(), 1);
    assert_in_order_per_key(&lanes.sent(), 6, 3);
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_dispatcher_writes_in_fewer_transactions_than_it_sends_messages() {
    let db = database().await;
    let pool = db.pool().await;
    publish_each(&pool, 40, 1).await;
    let lanes = Lanes::taking(Duration::from_millis(20));
    let before = transactions_so_far(&pool).await;
    let running = Running::start(Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(8, Duration::from_millis(20)),
    ));

    eventually("every message to be sent", || async {
        (lanes.sent().len() == 40).then_some(())
    })
    .await;
    running.shut_down().await;

    let written = transactions_so_far(&pool).await - before;
    assert_eq!(left_in_outbox(&pool).await, 0);
    assert!(written < 20, "{written} transactions for 40 messages");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_that_is_woken_looks_for_messages_without_waiting_for_its_poll_interval() {
    let db = database().await;
    let pool = db.pool().await;
    publish(&pool, "wallet-1", "note", "0:0").await.unwrap();
    let lanes = Lanes::taking(Duration::ZERO);
    let dispatcher = Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(2, Duration::from_secs(3600)),
    );
    let wake = dispatcher.wake();
    let running = Running::start(dispatcher);
    eventually("the first message to be sent and deleted", || async {
        (left_in_outbox(&pool).await == 0).then_some(())
    })
    .await;

    publish(&pool, "wallet-1", "note", "0:1").await.unwrap();
    wake.wake();

    eventually("the woken dispatcher to send the message", || async {
        (lanes.sent().len() == 2).then_some(())
    })
    .await;
    running.shut_down().await;
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_that_fails_among_others_is_retried_and_holds_back_only_its_key() {
    let db = database().await;
    let pool = db.pool().await;
    publish_each(&pool, 4, 2).await;
    let lanes = Lanes::taking(Duration::from_millis(10)).refusing("0:0");
    let running = Running::start(Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(4, Duration::from_millis(20)),
    ));

    eventually("the messages of the other keys to be sent", || async {
        (lanes.sent().len() == 6).then_some(())
    })
    .await;
    running.shut_down().await;

    let mut sent = lanes.sent();
    sent.sort();
    assert_eq!(sent, vec!["1:0", "1:1", "2:0", "2:1", "3:0", "3:1"]);
    assert_eq!(left_in_outbox(&pool).await, 2);
    let (attempts, released, retry_in, error) = retry_of(&pool, "0:0").await.unwrap();
    assert_eq!((attempts, released), (1, true));
    assert!(retry_in > 5.0 && retry_in <= 10.0, "retry in {retry_in}");
    assert_eq!(error.as_deref(), Some("the broker refused"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_that_is_shut_down_finishes_the_sends_it_started_and_deletes_them() {
    let db = database().await;
    let pool = db.pool().await;
    publish_each(&pool, 2, 2).await;
    let lanes = Lanes::taking(Duration::from_millis(500));
    let running = Running::start(Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(2, Duration::from_millis(20)),
    ));
    eventually("two messages to be on their way", || async {
        (lanes.most() == 2).then_some(())
    })
    .await;

    running.shut_down().await;

    let mut sent = lanes.sent();
    sent.sort();
    assert_eq!(sent, vec!["0:0", "1:0"]);
    assert_eq!(left_in_outbox(&pool).await, 2);
    let leased: i64 =
        sqlx::query_scalar("SELECT count(*) FROM outlast_outbox WHERE lease_until > now()")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(leased, 0);
}

#[derive(Clone, Default)]
struct FirstHeld {
    calls: Arc<AtomicUsize>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    sent: Arc<Mutex<Vec<String>>>,
}

impl FirstHeld {
    fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }
}

impl Transport for FirstHeld {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let payload: String = message.payload()?;
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.sent.lock().unwrap().push(payload);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_dispatcher_takes_over_its_own_send_that_outlives_its_lease() {
    let db = database().await;
    let pool = db.pool().await;
    publish(&pool, "wallet-1", "note", "1").await.unwrap();
    publish(&pool, "wallet-1", "note", "2").await.unwrap();
    make_available(&pool).await;
    let wire = FirstHeld::default();
    let running = Running::start(Dispatcher::new(
        db.pool().await,
        wire.clone(),
        sending_at_once(2, Duration::from_millis(20)),
    ));
    within("the first send to start", wire.entered.notified()).await;

    end_leases(&pool).await;
    eventually("the dispatcher to send 1 again, then 2", || async {
        (wire.sent() == ["1", "2"]).then_some(())
    })
    .await;
    wire.release.notify_one();
    eventually("the first send to finish", || async {
        (wire.sent().len() == 3).then_some(())
    })
    .await;
    running.shut_down().await;

    assert_eq!(wire.sent(), vec!["1", "2", "1"]);
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_shut_down_when_its_last_result_cannot_be_stored_leaves_the_message_to_its_lease()
 {
    let db = database().await;
    let pool = db.pool().await;
    publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    make_available(&pool).await;
    let dispatching = db.pool().await;
    let wire = FirstHeld::default();
    let running = Running::start(Dispatcher::new(
        dispatching.clone(),
        wire.clone(),
        sending_at_once(1, Duration::from_millis(20)),
    ));
    within("the send to start", wire.entered.notified()).await;

    running.stop.send(()).unwrap();
    dispatching.close().await;
    wire.release.notify_one();
    within("the dispatcher to return", running.ran)
        .await
        .unwrap();

    let leased: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM outlast_outbox WHERE lease_token IS NOT NULL AND lease_until > now()",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(wire.sent(), vec!["charged"]);
    assert_eq!(left_in_outbox(&pool).await, 1);
    assert_eq!(leased, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_dispatchers_that_share_an_outbox_send_each_message_once_and_in_order_per_key() {
    let db = database().await;
    let pool = db.pool().await;
    publish_each(&pool, 10, 6).await;
    let lanes = Lanes::taking(Duration::from_millis(5));
    let mut running = Vec::new();
    for _ in 0..3 {
        running.push(Running::start(Dispatcher::new(
            db.pool().await,
            lanes.clone(),
            sending_at_once(4, Duration::from_millis(20)),
        )));
    }

    eventually("every message to be sent", || async {
        (lanes.sent().len() >= 60).then_some(())
    })
    .await;
    for dispatcher in running {
        dispatcher.shut_down().await;
    }

    assert_eq!(lanes.most_of_a_key(), 1);
    assert_in_order_per_key(&lanes.sent(), 10, 6);
    assert_eq!(left_in_outbox(&pool).await, 0);
}

async fn rows_read_without_an_index(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT coalesce(seq_tup_read, 0) FROM pg_stat_user_tables \
         WHERE relname = 'outlast_outbox'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_that_started_on_an_empty_outbox_does_not_read_all_of_one_that_grew() {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query("ANALYZE outlast_outbox")
        .execute(&pool)
        .await
        .unwrap();
    let lanes = Lanes::taking(Duration::ZERO);
    let sending = db.pool().await;
    let dispatcher = Dispatcher::new(
        sending.clone(),
        lanes.clone(),
        sending_at_once(4, Duration::from_millis(5)),
    );
    for _ in 0..8 {
        assert_eq!(dispatcher.run_once().await.unwrap(), None);
    }
    let running = Running::start(dispatcher);
    tokio::time::sleep(Duration::from_millis(200)).await;
    sqlx::query(
        "INSERT INTO outlast_outbox (message_id, key, kind, payload) \
         SELECT gen_random_uuid(), 'key-' || n, 'note', to_jsonb(n || ':0') \
         FROM generate_series(1, 5000) n",
    )
    .execute(&pool)
    .await
    .unwrap();

    eventually("some messages to be sent", || async {
        (lanes.sent().len() >= 40).then_some(())
    })
    .await;
    running.shut_down().await;
    sending.close().await;

    let read = eventually("the statistics of the dispatcher", || async {
        Some(rows_read_without_an_index(&pool).await)
    })
    .await;
    assert_eq!(read, 0, "rows of the outbox were read without an index");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_that_never_runs_out_of_messages_still_shuts_down() {
    let db = database().await;
    let pool = db.pool().await;
    publish_each(&pool, 400, 5).await;
    let lanes = Lanes::taking(Duration::ZERO);
    let running = Running::start(Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(4, Duration::from_millis(20)),
    ));
    eventually("some messages to be sent", || async {
        (lanes.sent().len() >= 20).then_some(())
    })
    .await;

    running.shut_down().await;

    let left = left_in_outbox(&pool).await;
    assert!(left > 0, "the dispatcher sent everything before it stopped");
    assert_eq!(left as usize + lanes.sent().len(), 2000);
}

struct Listening {
    stop: tokio::sync::oneshot::Sender<()>,
    ran: tokio::task::JoinHandle<Result<(), sqlx::Error>>,
}

impl Listening {
    fn start(pool: PgPool, wake: outlast::outbox::Wake) -> Listening {
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let ran = tokio::spawn(async move {
            outlast::outbox::wake_on_notify(&pool, wake, async {
                let _ = stopped.await;
            })
            .await
        });
        Listening { stop, ran }
    }

    async fn shut_down(self) {
        self.stop.send(()).unwrap();
        within("the listener to shut down", self.ran)
            .await
            .unwrap()
            .unwrap();
    }
}

async fn listeners(pool: &PgPool) -> Vec<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity WHERE query LIKE 'LISTEN %' AND pid <> pg_backend_pid()",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_that_listens_sends_a_message_notified_by_another_process_without_waiting_for_its_poll_interval()
 {
    let db = database().await;
    let pool = db.pool().await;
    let lanes = Lanes::taking(Duration::ZERO);
    let dispatcher = Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(2, Duration::from_secs(3600)),
    );
    let listening = Listening::start(db.pool().await, dispatcher.wake());
    let running = Running::start(dispatcher);
    eventually("the dispatcher to listen", || async {
        (!listeners(&pool).await.is_empty()).then_some(())
    })
    .await;

    let elsewhere = db.pool().await;
    publish(&elsewhere, "wallet-1", "note", "0:0")
        .await
        .unwrap();
    outlast::outbox::Notifier::new(elsewhere).notify();

    eventually("the notified dispatcher to send the message", || async {
        (lanes.sent().len() == 1).then_some(())
    })
    .await;
    listening.shut_down().await;
    running.shut_down().await;
    assert_eq!(left_in_outbox(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dispatcher_whose_listening_connection_was_cut_hears_notifies_again() {
    let db = database().await;
    let pool = db.pool().await;
    let lanes = Lanes::taking(Duration::ZERO);
    let dispatcher = Dispatcher::new(
        db.pool().await,
        lanes.clone(),
        sending_at_once(2, Duration::from_secs(3600)),
    );
    let listening = Listening::start(db.pool().await, dispatcher.wake());
    let running = Running::start(dispatcher);
    let first = eventually("the dispatcher to listen", || async {
        listeners(&pool).await.pop()
    })
    .await;

    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(first)
        .execute(&pool)
        .await
        .unwrap();
    eventually("the dispatcher to listen on a new connection", || async {
        listeners(&pool).await.into_iter().find(|pid| *pid != first)
    })
    .await;

    let elsewhere = db.pool().await;
    publish(&elsewhere, "wallet-1", "note", "0:0")
        .await
        .unwrap();
    outlast::outbox::Notifier::new(elsewhere).notify();

    eventually(
        "the dispatcher to send the message notified after the cut",
        || async { (lanes.sent().len() == 1).then_some(()) },
    )
    .await;
    listening.shut_down().await;
    running.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn notifies_from_many_tasks_at_once_fold_into_few_and_one_asked_during_the_spacing_is_still_sent()
 {
    let db = database().await;
    let pool = db.pool().await;
    let mut listener = sqlx::postgres::PgListener::connect_with(&pool)
        .await
        .unwrap();
    listener.listen("outlast_outbox").await.unwrap();
    let notifier = outlast::outbox::Notifier::new(db.pool().await);

    let mut notifying = JoinSet::new();
    for _ in 0..50 {
        let notifier = notifier.clone();
        notifying.spawn(async move { notifier.notify() });
    }
    while let Some(done) = notifying.join_next().await {
        done.unwrap();
    }
    let mut heard = 0;
    while let Ok(Ok(Some(_))) =
        tokio::time::timeout(Duration::from_millis(500), listener.try_recv()).await
    {
        heard += 1;
    }
    assert!((1..=2).contains(&heard), "{heard} notifies for 50 calls");

    notifier.notify();
    within("the first notify of a new burst", listener.recv())
        .await
        .unwrap();
    notifier.notify();
    let later = within("a notify asked during the spacing", listener.recv())
        .await
        .unwrap();
    assert_eq!(later.channel(), "outlast_outbox");
}

#[tokio::test]
async fn a_claim_reaches_the_messages_it_takes_through_an_index_however_many_wait() {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query(
        "INSERT INTO outlast_outbox (message_id, key, kind, payload, available_at) \
         SELECT gen_random_uuid(), 'key-' || n, 'many', '{}', now() - interval '1 minute' \
         FROM generate_series(1, 20000) n",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE outlast_outbox")
        .execute(&pool)
        .await
        .unwrap();
    let plan = outlast_testkit::generic_plan(
        &pool,
        include_str!("../src/sql/outbox_claim.sql"),
        "gen_random_uuid(), 30, ARRAY['many'], 10",
    )
    .await;
    assert!(
        plan.contains(" on outlast_outbox"),
        "the plan reads no table:\n{plan}"
    );
    assert!(
        !plan.contains("Seq Scan on outlast_outbox"),
        "the claim reads the whole table under a generic plan:\n{plan}"
    );
}

#[tokio::test]
async fn a_claim_planned_while_no_message_is_available_still_reaches_them_through_an_index() {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query(
        "INSERT INTO outlast_outbox (message_id, key, kind, payload, available_at) \
         SELECT gen_random_uuid(), 'key-' || n, 'many', '{}', now() + interval '1 hour' \
         FROM generate_series(1, 20000) n",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE outlast_outbox")
        .execute(&pool)
        .await
        .unwrap();
    let plan = outlast_testkit::generic_plan(
        &pool,
        include_str!("../src/sql/outbox_claim.sql"),
        "gen_random_uuid(), 30, ARRAY['many'], 10",
    )
    .await;
    assert!(
        plan.contains(" on outlast_outbox"),
        "the plan reads no table:\n{plan}"
    );
    assert!(
        !plan.contains("Seq Scan on outlast_outbox"),
        "a claim planned while nothing was available reads the whole table:\n{plan}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_send_that_outlasts_the_send_timeout_is_dropped_and_retried_while_the_dispatcher_holds_the_lease()
 {
    let db = database().await;
    let pool = db.pool().await;
    let id = publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    make_available(&pool).await;
    let wire = FirstHeld::default();
    let dispatcher = Dispatcher::new(pool.clone(), wire.clone(), {
        let mut changed = config(Duration::from_secs(30));
        changed.send_within = Some(Duration::from_millis(50));
        changed
    });

    let outcome = within("the send to time out", dispatcher.run_once())
        .await
        .unwrap();

    assert!(
        matches!(outcome, Some(Outcome::Retrying { attempt: 1, .. })),
        "{outcome:?}"
    );
    let (token, lease_until, _, last_error, attempts) = row_of(&pool, id).await;
    assert_eq!((token, lease_until, attempts), (None, None, 1));
    assert!(
        last_error.as_deref().unwrap_or_default().contains("50ms"),
        "{last_error:?}"
    );
    wire.release.notify_one();
    make_available(&pool).await;
    assert!(matches!(
        dispatcher.run_once().await.unwrap(),
        Some(Outcome::Delivered(_))
    ));
    assert_eq!(wire.sent(), vec!["charged"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_dispatcher_whose_send_timeout_is_below_its_lease_never_sends_a_key_out_of_order()
{
    let db = database().await;
    let pool = db.pool().await;
    publish(&pool, "wallet-1", "note", "1").await.unwrap();
    publish(&pool, "wallet-1", "note", "2").await.unwrap();
    make_available(&pool).await;
    let wire = FirstHeld::default();
    let running = Running::start(Dispatcher::new(db.pool().await, wire.clone(), {
        let mut changed = sending_at_once(2, Duration::from_millis(20));
        changed.backoff = Backoff::new(Duration::from_millis(10), Duration::from_millis(10));
        changed.send_within = Some(Duration::from_millis(100));
        changed
    }));
    within("the first send to start", wire.entered.notified()).await;

    eventually("the dispatcher to send 1 again, then 2", || async {
        (wire.sent() == ["1", "2"] && left_in_outbox(&pool).await == 0).then_some(())
    })
    .await;
    wire.release.notify_one();
    running.shut_down().await;

    assert_eq!(wire.sent(), vec!["1", "2"]);
    assert_eq!(wire.calls.load(Ordering::SeqCst), 3);
}

#[test]
fn a_message_for_a_test_of_a_transport_needs_no_database() {
    let message = Message::new("wallet-1", "charged", &300).unwrap();

    assert_eq!(
        (message.key.as_str(), message.kind.as_str()),
        ("wallet-1", "charged")
    );
    assert_eq!(message.payload::<i64>().unwrap(), 300);
    assert_eq!(message.attempt, 1);
}

async fn lease_version(pool: &PgPool) -> (Uuid, String) {
    sqlx::query_as(
        "SELECT lease_token, xmin::text FROM outlast_outbox WHERE lease_token IS NOT NULL",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_dispatcher_extends_a_send_even_while_draining_on_shutdown() {
    let db = database().await;
    let pool = db.pool().await;
    let id = publish(&pool, "key", "note", "1").await.unwrap();
    publish(&pool, "key", "note", "2").await.unwrap();
    make_available(&pool).await;
    let wire = FirstHeld::default();
    let mut options = config(Duration::from_millis(600));
    options.extend_up_to = Some(Duration::from_secs(30));
    options.poll_interval = Duration::from_secs(60);
    let running = Running::start(Dispatcher::new(pool.clone(), wire.clone(), options));
    within("send", wire.entered.notified()).await;
    running.stop.send(()).unwrap();
    let (token, mut version) = lease_version(&pool).await;
    for _ in 0..4 {
        version = eventually("another extension", || async {
            let (held, next) = lease_version(&pool).await;
            assert_eq!(held, token);
            (next != version).then_some(next)
        })
        .await;
    }
    assert!(!cancel(&pool, id).await.unwrap());
    let other = Dispatcher::new(pool.clone(), wire.clone(), DispatcherConfig::default());
    assert!(other.run_once().await.unwrap().is_none());
    wire.release.notify_one();
    within("shutdown", running.ran).await.unwrap();
    other.run_once().await.unwrap().unwrap();
    assert_eq!(wire.sent(), ["1", "2"]);
}

#[tokio::test]
async fn run_once_stops_extending_a_hung_send_and_is_fenced() {
    let db = database().await;
    let pool = db.pool().await;
    let id = publish(&pool, "key", "note", "1").await.unwrap();
    make_available(&pool).await;
    let wire = FirstHeld::default();
    let mut options = config(Duration::from_millis(600));
    options.extend_up_to = Some(Duration::from_millis(950));
    let first = Dispatcher::new(pool.clone(), wire.clone(), options);
    let task = tokio::spawn(async move { first.run_once().await.unwrap() });
    within("send", wire.entered.notified()).await;
    let (token, version) = lease_version(&pool).await;
    eventually("extension", || async {
        let (held, next) = lease_version(&pool).await;
        assert_eq!(held, token);
        (version != next).then_some(())
    })
    .await;
    let other = Dispatcher::new(pool.clone(), wire.clone(), DispatcherConfig::default());
    assert_eq!(takes_over(&other).await, Outcome::Delivered(id));
    wire.release.notify_one();
    assert_eq!(task.await.unwrap(), Some(Outcome::Fenced(id)));
}

#[tokio::test]
async fn a_dispatcher_extends_its_sends_together_skipping_locked_and_reclaimed_rows() {
    let db = database().await;
    let pool = db.pool().await;
    for key in ["a", "b", "c", "d"] {
        publish(&pool, key, "note", key).await.unwrap();
    }
    make_available(&pool).await;
    let release = Arc::new(Notify::new());
    let wire = Wire::new("first").held_until(&release);
    let mut options = sending_at_once(4, Duration::from_secs(30));
    options.lease = Duration::from_secs(3);
    options.extend_up_to = Some(Duration::from_secs(60));
    let running = Running::start(Dispatcher::new(pool.clone(), wire.clone(), options));
    within("send", wire.entered.notified()).await;
    let mut tx = pool.begin().await.unwrap();
    let locked: String =
        sqlx::query_scalar("SELECT xmin::text FROM outlast_outbox WHERE key = 'a' FOR UPDATE")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    let replaced: String = sqlx::query_scalar(
        "UPDATE outlast_outbox SET lease_token = $1 WHERE key = 'b' RETURNING xmin::text",
    )
    .bind(Uuid::new_v4())
    .fetch_one(&pool)
    .await
    .unwrap();
    let versions = || {
        sqlx::query_scalar::<_, String>("SELECT xmin::text FROM outlast_outbox ORDER BY key")
            .fetch_all(&pool)
    };
    let before = versions().await.unwrap();
    eventually("both free rows extended in one transaction", || async {
        let rows = versions().await.unwrap();
        assert_eq!(rows[0], locked);
        assert_eq!(rows[1], replaced);
        assert_eq!(rows[2], rows[3]);
        (rows[2] != before[2]).then_some(())
    })
    .await;
    tx.rollback().await.unwrap();
    running.stop.send(()).unwrap();
    release.notify_waiters();
    within("shutdown", running.ran).await.unwrap();
    assert_eq!(left_in_outbox(&pool).await, 1);
}

#[tokio::test]
async fn a_locked_head_never_exposes_its_successor_when_the_number_of_keys_changes() {
    let db = database().await;
    let pool = db.pool().await;
    let head = publish(&pool, "z", "note", "z1").await.unwrap();
    publish(&pool, "z", "note", "z2").await.unwrap();
    let other = publish(&pool, "a", "note", "a1").await.unwrap();
    make_available(&pool).await;
    let wire = Wire::new("wire");
    let dispatcher = Dispatcher::new(pool.clone(), wire.clone(), config(Duration::from_secs(60)));
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM outlast_outbox WHERE message_id = $1 FOR UPDATE")
        .bind(head)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    within("the dispatcher to skip the locked head", async {
        assert_eq!(dispatcher.run_once().await.unwrap(), Some(Outcome::Delivered(other)));
        assert_eq!(dispatcher.run_once().await.unwrap(), None);
        for key in 1..32 {
            publish(&pool, &format!("k{key}"), "unknown", "held").await.unwrap();
            if matches!(key, 7 | 15 | 31) {
                assert_eq!(dispatcher.run_once().await.unwrap(), None);
                let middle = publish(&pool, "m", "note", &format!("m{key}")).await.unwrap();
                sqlx::query("UPDATE outlast_outbox SET available_at = now() - interval '1 minute' WHERE message_id = $1")
                    .bind(middle).execute(&pool).await.unwrap();
                assert_eq!(dispatcher.run_once().await.unwrap(), Some(Outcome::Delivered(middle)));
                assert_eq!(dispatcher.run_once().await.unwrap(), None);
            }
        }
    }).await;
    tx.rollback().await.unwrap();
    drain(&dispatcher).await;
    assert_eq!(wire.payloads(), vec!["a1", "m7", "m15", "m31", "z1", "z2"]);
    assert_eq!(left_in_outbox(&pool).await, 31);
}
