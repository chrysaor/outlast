use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast_testkit::{Postgres, eventually, within};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgConnection, PgPool};
use tokio::sync::{Barrier, Notify};
use uuid::Uuid;

const EFFECT: &str = "CREATE TABLE effect (seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
                      worker text NOT NULL, note text NOT NULL)";
const LEASE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(20);

async fn database() -> Postgres {
    let migrations = outlast::migrations()
        .into_iter()
        .map(|migration| migration.sql)
        .chain([EFFECT]);
    Postgres::start(migrations).await
}

type Sent = Arc<Mutex<Vec<(&'static str, String)>>>;

struct Work {
    worker: &'static str,
    sent: Sent,
    meets: Mutex<Option<Arc<Barrier>>>,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
}

impl Work {
    fn of(worker: &'static str) -> Work {
        Work {
            worker,
            sent: Arc::default(),
            meets: Mutex::default(),
            entered: Arc::default(),
            release: None,
        }
    }

    fn sending_to(mut self, sent: &Sent) -> Work {
        self.sent = sent.clone();
        self
    }

    fn meeting(self, other: &Arc<Barrier>) -> Work {
        *self.meets.lock().unwrap() = Some(other.clone());
        self
    }

    fn held_until(mut self, release: &Arc<Notify>) -> Work {
        self.release = Some(release.clone());
        self
    }

    async fn begin(&self) {
        let meets = self.meets.lock().unwrap().take();
        if let Some(other) = meets {
            other.wait().await;
        }
        self.entered.notify_one();
        if let Some(release) = &self.release {
            release.notified().await;
        }
    }

    async fn write(&self, conn: &mut PgConnection, note: &str) -> Result<(), sqlx::Error> {
        self.begin().await;
        sqlx::query("INSERT INTO effect (worker, note) VALUES ($1, $2)")
            .bind(self.worker)
            .bind(note)
            .execute(conn)
            .await?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Tally {
    total: i64,
}

enum Note {
    Open,
    Add(i64),
}

macro_rules! release {
    ($name:ident, $outlast:ident) => {
        mod $name {
            use super::*;
            pub use $outlast::{deadline, events, inbox, outbox, projection, saga};

            pub const NAME: &str = stringify!($name);

            impl outbox::Transport for Work {
                fn kinds(&self) -> Vec<String> {
                    vec!["note".to_owned()]
                }

                async fn send(&self, message: &outbox::Message) -> Result<(), outbox::BoxError> {
                    self.begin().await;
                    let note = message.payload()?;
                    self.sent.lock().unwrap().push((self.worker, note));
                    Ok(())
                }
            }

            impl deadline::DeadlineHandler for Work {
                fn kinds(&self) -> Vec<String> {
                    vec!["reminder".to_owned()]
                }

                async fn handle(
                    &self,
                    conn: &mut PgConnection,
                    deadline: &deadline::Deadline,
                ) -> Result<(), deadline::BoxError> {
                    let note: String = deadline.payload()?;
                    Ok(self.write(conn, &note).await?)
                }
            }

            impl projection::Projection for Work {
                async fn apply(
                    &self,
                    conn: &mut PgConnection,
                    event: &events::Recorded,
                ) -> Result<(), projection::BoxError> {
                    let note = event.payload.as_str().ok_or("no note")?;
                    Ok(self.write(conn, note).await?)
                }
            }

            impl saga::Saga for Work {
                const KIND: &'static str = "tally";
                type State = Tally;
                type Message = Note;
                type Effect = String;

                fn id(&self, _: &Note) -> String {
                    "t1".to_owned()
                }

                fn start(&self, message: &Note) -> Option<saga::Step<Tally, String>> {
                    match message {
                        Note::Open => Some(
                            saga::Step::to(Tally { total: 0 })
                                .effect("opened".to_owned())
                                .deadline(LEASE),
                        ),
                        Note::Add(_) => None,
                    }
                }

                fn handle(&self, state: Tally, message: &Note) -> saga::Step<Tally, String> {
                    match message {
                        Note::Open => saga::Step::to(state),
                        Note::Add(n) => saga::Step::to(Tally {
                            total: state.total + n,
                        })
                        .effect(format!("add {n}")),
                    }
                }

                fn timeout(&self, state: Tally) -> saga::Step<Tally, String> {
                    let note = format!("closed at {}", state.total);
                    saga::Step::end(state)
                        .effect(note)
                        .send("note", "tally-closed")
                }

                async fn perform(
                    &self,
                    conn: &mut PgConnection,
                    note: String,
                ) -> Result<(), saga::BoxError> {
                    Ok(self.write(conn, &note).await?)
                }
            }

            pub fn dispatcher(pool: &PgPool, work: Work) -> outbox::Dispatcher<Work> {
                let mut config = outbox::DispatcherConfig::default();
                config.lease = LEASE;
                config.poll_interval = POLL;
                outbox::Dispatcher::new(pool.clone(), work, config)
            }

            pub fn worker<H: deadline::DeadlineHandler>(
                pool: &PgPool,
                handler: H,
            ) -> deadline::DeadlineWorker<H> {
                let mut config = deadline::WorkerConfig::default();
                config.lease = LEASE;
                config.poll_interval = POLL;
                config.batch = 1;
                deadline::DeadlineWorker::new(pool.clone(), handler, config)
            }

            pub fn runner(pool: &PgPool, work: Work) -> projection::Runner<Work> {
                let mut config = projection::RunnerConfig::default();
                config.lease = LEASE;
                config.poll_interval = POLL;
                config.batch = 2;
                projection::Runner::new(pool.clone(), "notes", work, config)
            }

            pub async fn append(pool: &PgPool, note: &str) {
                let mut tx = pool.begin().await.unwrap();
                events::append(
                    &mut tx,
                    &events::Stream::new("notebook", "n1"),
                    events::Expected::Any,
                    &[events::NewEvent::new("noted", &note).unwrap()],
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
            }

            pub async fn deliver(pool: &PgPool, message_id: Uuid, note: Note) -> saga::Delivery {
                let mut tx = pool.begin().await.unwrap();
                let delivery = saga::deliver(&mut tx, &Work::of(NAME), message_id, &note)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                delivery
            }
        }
    };
}

release!(current, outlast);
release!(released, outlast_released);
release!(older, outlast_older);

async fn run(pool: &PgPool, sql: &'static str) {
    sqlx::raw_sql(sql).execute(pool).await.unwrap();
}

async fn count(pool: &PgPool, sql: &'static str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

async fn effects(pool: &PgPool) -> Vec<(String, String)> {
    sqlx::query_as("SELECT worker, note FROM effect ORDER BY seq")
        .fetch_all(pool)
        .await
        .unwrap()
}

fn by(worker: &str, note: &str) -> (String, String) {
    (worker.to_owned(), note.to_owned())
}

const DUE: &str = "UPDATE outlast_deadline SET due_at = now() - interval '1 minute'";

#[test]
fn the_release_the_tests_run_beside_is_the_last_one() {
    let pinned = include_str!("../Cargo.toml")
        .lines()
        .find(|line| line.starts_with("outlast-released"))
        .and_then(|line| line.split('"').find_map(|part| part.strip_prefix('=')))
        .unwrap();
    let current = env!("CARGO_PKG_VERSION");
    let before = include_str!("../../CHANGELOG.md")
        .lines()
        .filter_map(|line| line.strip_prefix("## [")?.split_once("] - "))
        .map(|(version, _)| version)
        .find(|version| *version != current)
        .unwrap();
    assert!(
        pinned == current || pinned == before,
        "outlast-released is {pinned}, and the releases are {before} and {current}"
    );
}

#[test]
fn the_migrations_of_the_last_release_are_the_first_of_the_current_ones() {
    macro_rules! entries {
        ($release:ident, $part:ident) => {
            $release::$part::MIGRATIONS
                .iter()
                .map(|m| (m.part, m.name, m.sql))
                .collect::<Vec<_>>()
        };
    }
    macro_rules! check {
        ($part:ident) => {{
            let current = entries!(current, $part);
            assert!(current.starts_with(&entries!(released, $part)));
            assert!(current.starts_with(&entries!(older, $part)));
        }};
    }
    check!(outbox);
    check!(inbox);
    check!(deadline);
    check!(saga);
    check!(events);
    check!(projection);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dispatchers_of_two_releases_send_each_message_once_and_in_order_per_key() {
    let db = database().await;
    let pool = db.pool().await;
    for n in 0..6 {
        for key in 0..10 {
            let (name, note) = (format!("key-{key}"), format!("{key}:{n}"));
            if n % 2 == 0 {
                released::outbox::publish(&pool, &name, "note", &note)
                    .await
                    .unwrap();
            } else {
                current::outbox::publish(&pool, &name, "note", &note)
                    .await
                    .unwrap();
            }
        }
    }
    let (sent, both) = (Sent::default(), Arc::new(Barrier::new(2)));
    let old = released::dispatcher(
        &db.pool().await,
        Work::of("released").sending_to(&sent).meeting(&both),
    );
    let new = current::dispatcher(
        &db.pool().await,
        Work::of("current").sending_to(&sent).meeting(&both),
    );

    within("both releases to empty the outbox", async {
        tokio::join!(
            async { while old.run_once().await.unwrap().is_some() {} },
            async { while new.run_once().await.unwrap().is_some() {} },
        )
    })
    .await;

    let sent = sent.lock().unwrap().clone();
    for release in ["released", "current"] {
        assert!(sent.iter().any(|(worker, _)| *worker == release));
    }
    for key in 0..10 {
        let of_key: Vec<&str> = sent
            .iter()
            .map(|(_, note)| note.as_str())
            .filter(|note| note.starts_with(&format!("{key}:")))
            .collect();
        let expected: Vec<String> = (0..6).map(|n| format!("{key}:{n}")).collect();
        assert_eq!(of_key, expected);
    }
    assert_eq!(sent.len(), 60);
    assert_eq!(count(&pool, "SELECT count(*) FROM outlast_outbox").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_of_two_releases_run_each_deadline_once() {
    let db = database().await;
    let pool = db.pool().await;
    for n in 0..30 {
        released::deadline::schedule(&pool, "reminder", &format!("old {n}"), Duration::ZERO)
            .await
            .unwrap();
        current::deadline::schedule(&pool, "reminder", &format!("new {n}"), Duration::ZERO)
            .await
            .unwrap();
    }
    run(&pool, DUE).await;
    let both = Arc::new(Barrier::new(2));
    let old = released::worker(&db.pool().await, Work::of("released").meeting(&both));
    let new = current::worker(&db.pool().await, Work::of("current").meeting(&both));

    within("both releases to run every deadline", async {
        tokio::join!(
            async { while old.run_once().await.unwrap().is_some() {} },
            async { while new.run_once().await.unwrap().is_some() {} },
        )
    })
    .await;

    for sql in [
        "SELECT count(*) FROM effect",
        "SELECT count(DISTINCT note) FROM effect",
    ] {
        assert_eq!(count(&pool, sql).await, 60);
    }
    assert_eq!(
        count(&pool, "SELECT count(DISTINCT worker) FROM effect").await,
        2
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM outlast_deadline").await,
        0
    );
}

macro_rules! between {
    ($test:ident, $first:ident, $second:ident) => {
        mod $test {
            use super::*;

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn a_publish_waits_for_the_open_publish_of_its_key() {
                let db = database().await;
                let pool = db.pool().await;
                let mut open = pool.begin().await.unwrap();
                $first::outbox::publish(&mut *open, "key", "note", "1")
                    .await
                    .unwrap();
                let other = db.pool().await;
                let waiting = tokio::spawn(async move {
                    $second::outbox::publish(&other, "key", "note", "2")
                        .await
                        .unwrap()
                });
                eventually("the second publish to wait for the key", || async {
                    let waits = count(
                        &pool,
                        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                    )
                    .await;
                    (waits == 1).then_some(())
                })
                .await;

                open.commit().await.unwrap();
                within("the second publish to end", waiting).await.unwrap();

                let sent = Sent::default();
                let dispatcher = $first::dispatcher(&pool, Work::of("any").sending_to(&sent));
                while dispatcher.run_once().await.unwrap().is_some() {}
                assert_eq!(
                    *sent.lock().unwrap(),
                    [("any", "1".to_owned()), ("any", "2".to_owned())]
                );
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn a_message_is_taken_over_and_the_late_dispatcher_is_fenced() {
                let db = database().await;
                let pool = db.pool().await;
                let id = $first::outbox::publish(&pool, "key", "note", "1")
                    .await
                    .unwrap();
                let (sent, release) = (Sent::default(), Arc::new(Notify::new()));
                let slow = Work::of("first").sending_to(&sent).held_until(&release);
                let entered = slow.entered.clone();
                let late = $first::dispatcher(&db.pool().await, slow);
                let late = tokio::spawn(async move { late.run_once().await.unwrap() });
                within("the first dispatcher to send", entered.notified()).await;
                let heir = $second::dispatcher(&pool, Work::of("second").sending_to(&sent));

                let before = heir.run_once().await.unwrap();
                run(
                    &pool,
                    "UPDATE outlast_outbox SET lease_until = now() - interval '1 minute'",
                )
                .await;
                let taken = heir.run_once().await.unwrap();
                release.notify_one();
                let late = within("the first dispatcher to end", late).await.unwrap();

                assert_eq!(before, None);
                assert_eq!(taken, Some($second::outbox::Outcome::Delivered(id)));
                assert_eq!(late, Some($first::outbox::Outcome::Fenced(id)));
                assert_eq!(
                    *sent.lock().unwrap(),
                    [("second", "1".to_owned()), ("first", "1".to_owned())]
                );
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn a_deadline_is_taken_over_and_the_late_worker_is_rolled_back() {
                let db = database().await;
                let pool = db.pool().await;
                let id = $first::deadline::schedule(&pool, "reminder", "pay", Duration::ZERO)
                    .await
                    .unwrap()
                    .0;
                run(&pool, DUE).await;
                let release = Arc::new(Notify::new());
                let slow = Work::of("first").held_until(&release);
                let entered = slow.entered.clone();
                let late = $first::worker(&db.pool().await, slow);
                let late = tokio::spawn(async move { late.run_once().await.unwrap() });
                within("the first worker to run", entered.notified()).await;
                let heir = $second::worker(&pool, Work::of("second"));

                let before = heir.run_once().await.unwrap();
                run(
                    &pool,
                    "UPDATE outlast_deadline SET lease_until = now() - interval '1 minute'",
                )
                .await;
                let taken = heir.run_once().await.unwrap();
                release.notify_one();
                let late = within("the first worker to end", late).await.unwrap();

                use $first::deadline as first;
                use $second::deadline as second;
                assert_eq!(before, None);
                assert_eq!(
                    taken,
                    Some(second::Outcome::Completed(second::DeadlineId(id)))
                );
                assert_eq!(late, Some(first::Outcome::Fenced(first::DeadlineId(id))));
                assert_eq!(effects(&pool).await, [by("second", "pay")]);
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn a_projection_goes_on_from_where_the_other_release_left_it() {
                let db = database().await;
                let pool = db.pool().await;
                for note in ["1", "3", "5"] {
                    $first::append(&pool, note).await;
                    $second::append(&pool, &format!("{note}+")).await;
                }
                let one = $first::runner(&pool, Work::of("first"));
                let two = $second::runner(&pool, Work::of("second"));

                one.run_once().await.unwrap();
                let while_held = two.run_once().await.unwrap();
                one.release().await.unwrap();
                two.run_once().await.unwrap();
                two.release().await.unwrap();
                while one.run_once().await.unwrap().is_some() {}

                assert_eq!(while_held, None);
                assert_eq!(
                    effects(&pool).await,
                    [
                        by("first", "1"),
                        by("first", "1+"),
                        by("second", "3"),
                        by("second", "3+"),
                        by("first", "5"),
                        by("first", "5+"),
                    ]
                );
                let status = $second::projection::status(&pool, "notes")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(status.applied, 6);
                assert!(status.caught_up());
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn a_projection_is_taken_over_and_the_late_runner_is_rolled_back() {
                let db = database().await;
                let pool = db.pool().await;
                $first::append(&pool, "1").await;
                let release = Arc::new(Notify::new());
                let slow = Work::of("first").held_until(&release);
                let entered = slow.entered.clone();
                let late = $first::runner(&db.pool().await, slow);
                let late = tokio::spawn(async move { late.run_once().await.unwrap() });
                within("the first runner to apply", entered.notified()).await;
                run(
                    &pool,
                    "UPDATE outlast_projection SET lease_until = now() - interval '1 minute'",
                )
                .await;

                let taken = $second::runner(&pool, Work::of("second"))
                    .run_once()
                    .await
                    .unwrap();
                release.notify_one();
                let late = within("the first runner to end", late).await.unwrap();

                assert!(matches!(
                    taken,
                    Some($second::projection::Outcome::Applied { events: 1, .. })
                ));
                assert_eq!(late, Some($first::projection::Outcome::Fenced));
                assert_eq!(effects(&pool).await, [by("second", "1")]);
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn a_saga_that_one_release_started_goes_on_in_the_other() {
                let db = database().await;
                let pool = db.pool().await;
                let opened = Uuid::new_v4();

                let deliveries = (
                    $first::deliver(&pool, opened, Note::Open).await,
                    $second::deliver(&pool, opened, Note::Open).await,
                    $second::deliver(&pool, Uuid::new_v4(), Note::Add(2)).await,
                    $first::deliver(&pool, Uuid::new_v4(), Note::Add(3)).await,
                );
                run(&pool, DUE).await;
                let timeouts = $second::saga::Timeouts::new(Work::of("second"));
                let fired = $second::worker(&pool, timeouts).run_once().await.unwrap();
                let after = $first::deliver(&pool, Uuid::new_v4(), Note::Add(4)).await;

                use $first::saga::Delivery as First;
                use $second::saga::Delivery as Second;
                assert_eq!(
                    deliveries,
                    (
                        First::Started,
                        Second::Duplicate,
                        Second::Handled,
                        First::Handled
                    )
                );
                assert!(matches!(
                    fired,
                    Some($second::deadline::Outcome::Completed(_))
                ));
                assert_eq!(after, First::Ended);
                assert_eq!(
                    effects(&pool).await,
                    [
                        by($first::NAME, "opened"),
                        by($second::NAME, "add 2"),
                        by($first::NAME, "add 3"),
                        by("second", "closed at 5"),
                    ]
                );
            }
        }
    };
}

between!(from_the_last_release_to_the_current, released, current);
between!(from_the_current_release_to_the_last, current, released);
between!(from_0_7_3_to_the_current, older, current);
between!(from_the_current_to_0_7_3, current, older);

#[tokio::test]
async fn rows_written_before_the_later_migrations_are_read_after_them() {
    let parts = [
        outlast::outbox::MIGRATIONS,
        outlast::inbox::MIGRATIONS,
        outlast::deadline::MIGRATIONS,
        outlast::saga::MIGRATIONS,
        outlast::events::MIGRATIONS,
        outlast::projection::MIGRATIONS,
    ];
    let first = parts.iter().map(|part| part[0].sql).chain([EFFECT]);
    let db = Postgres::start(first).await;
    let pool = db.pool().await;
    run(
        &pool,
        "INSERT INTO outlast_outbox (message_id, key, kind, payload, attempts, lease_token, lease_until, last_error) \
         VALUES (gen_random_uuid(), 'key', 'note', '\"sent before\"', 1, gen_random_uuid(), now() - interval '1 minute', 'refused'), \
                (gen_random_uuid(), 'key', 'note', '\"waiting\"', 0, NULL, NULL, NULL); \
         INSERT INTO outlast_inbox (consumer, message_id) \
         VALUES ('mailer', '00000000-0000-0000-0000-000000000001'); \
         INSERT INTO outlast_deadline (id, kind, payload, due_at, attempts, last_error, failed_at) \
         VALUES ('00000000-0000-0000-0000-000000000002', 'reminder', '\"failed\"', now() - interval '3 minutes', 5, 'refused', now()), \
                ('00000000-0000-0000-0000-000000000003', 'reminder', '\"due\"', now() - interval '2 minutes', 0, NULL, NULL), \
                ('00000000-0000-0000-0000-000000000004', 'durably-saga:tally', '\"t1\"', now() - interval '1 minute', 0, NULL, NULL); \
         INSERT INTO outlast_saga (kind, id, state, version, deadline_id) \
         VALUES ('tally', 't1', '{\"total\": 7}', 1, '00000000-0000-0000-0000-000000000004'); \
         INSERT INTO outlast_event (stream_kind, stream_id, version, event_id, event_type, payload, metadata) \
         VALUES ('notebook', 'n1', 1, gen_random_uuid(), 'noted', '\"applied\"', 'null'), \
                ('notebook', 'n1', 2, gen_random_uuid(), 'noted', '\"new\"', 'null'); \
         INSERT INTO outlast_projection (name, transaction_id, position, applied) \
         SELECT 'notes', transaction_id, position, 1 FROM outlast_event WHERE version = 1",
    )
    .await;
    for migration in parts.iter().flat_map(|part| &part[1..]) {
        run(&pool, migration.sql).await;
    }

    let waiting = current::outbox::waiting(&pool).await.unwrap();
    let overdue = current::deadline::overdue(&pool).await.unwrap();
    let failed = current::deadline::failed(&pool, 10).await.unwrap();
    assert_eq!(waiting.messages, 2);
    assert_eq!(overdue.failed, 1);
    assert!(overdue.oldest.unwrap() >= Duration::from_secs(120));
    assert_eq!(failed.len(), 1);
    assert!(
        current::deadline::run_again(&pool, failed[0].id)
            .await
            .unwrap()
    );

    let repeated = current::inbox::receive(&pool, "mailer", Uuid::from_u128(1))
        .await
        .unwrap();
    assert_eq!(repeated, current::inbox::Receipt::AlreadyProcessed);

    let deadlines = current::worker(&pool, Work::of("deadline"));
    while deadlines.run_once().await.unwrap().is_some() {}
    let timeouts = current::saga::Timeouts::new(Work::of("saga"));
    let timeouts = current::worker(&pool, timeouts);
    while timeouts.run_once().await.unwrap().is_some() {}
    let runner = current::runner(&pool, Work::of("projection"));
    while runner.run_once().await.unwrap().is_some() {}
    let sent = Sent::default();
    let dispatcher = current::dispatcher(&pool, Work::of("outbox").sending_to(&sent));
    while dispatcher.run_once().await.unwrap().is_some() {}

    assert_eq!(
        effects(&pool).await,
        [
            by("deadline", "due"),
            by("deadline", "failed"),
            by("saga", "closed at 7"),
            by("projection", "new"),
        ]
    );
    let sent: Vec<String> = sent
        .lock()
        .unwrap()
        .iter()
        .map(|(_, n)| n.clone())
        .collect();
    assert_eq!(sent, ["sent before", "waiting", "tally-closed"]);
    let state: serde_json::Value = sqlx::query_scalar("SELECT state FROM outlast_saga")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, json!({"total": 7}));
}

#[tokio::test]
async fn the_last_release_respects_an_extended_lease_and_recovers_after_the_sender_stops() {
    let db = database().await;
    let pool = db.pool().await;
    let id = released::outbox::publish(&pool, "k", "note", "one")
        .await
        .unwrap();
    run(
        &pool,
        "UPDATE outlast_outbox SET available_at = now() - interval '1 minute'",
    )
    .await;
    let work = Work::of("current").held_until(&Arc::new(Notify::new()));
    let entered = work.entered.clone();
    let mut options = current::outbox::DispatcherConfig::default();
    options.lease = Duration::from_millis(900);
    options.extend_up_to = Some(LEASE);
    let new = current::outbox::Dispatcher::new(pool.clone(), work, options);
    let old = released::dispatcher(&pool, Work::of("released"));
    let task = tokio::spawn(async move { new.run_once().await });
    within("new dispatcher to send", entered.notified()).await;
    let version = || {
        sqlx::query_scalar::<_, String>("SELECT xmin::text FROM outlast_outbox").fetch_one(&pool)
    };
    let before = version().await.unwrap();
    eventually("new dispatcher to extend", || async {
        (version().await.unwrap() != before).then_some(())
    })
    .await;
    assert!(old.run_once().await.unwrap().is_none());
    let legacy = older::dispatcher(&pool, Work::of("older"));
    assert!(legacy.run_once().await.unwrap().is_none());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let result = eventually("old dispatcher to take over", || async {
        old.run_once().await.unwrap()
    })
    .await;
    assert_eq!(result, released::outbox::Outcome::Delivered(id));
}
