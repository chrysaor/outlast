use std::time::Duration;

use outlast::events::{
    AppendError, Appended, Expected, MIGRATIONS, NewEvent, Position, Recorded, Stream, append,
    load, read_all, read_stream,
};
use outlast_testkit::{Postgres, eventually, within};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct PagesRead {
    pages: u32,
}

async fn database() -> Postgres {
    Postgres::start(MIGRATIONS.iter().map(|m| m.sql)).await
}

fn book(id: &str) -> Stream {
    Stream::new("book", id)
}

fn pages(pages: u32) -> NewEvent {
    NewEvent::new("pages-read", &PagesRead { pages }).unwrap()
}

async fn append_committed(
    pool: &PgPool,
    stream: &Stream,
    expected: Expected,
    events: &[NewEvent],
) -> Result<Appended, AppendError> {
    let mut tx = pool.begin().await.unwrap();
    let appended = append(&mut tx, stream, expected, events).await?;
    tx.commit().await.unwrap();
    Ok(appended)
}

async fn everything(pool: &PgPool) -> Vec<Recorded> {
    read_all(pool, Position::START, 1000).await.unwrap()
}

fn total(events: &[Recorded]) -> Vec<u32> {
    events
        .iter()
        .map(|event| event.payload::<PagesRead>().unwrap().pages)
        .collect()
}

async fn someone_waits_for_a_row_lock(pool: &PgPool) {
    eventually("the second append to wait for the first", || async {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'transactionid' AND NOT granted)",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        waiting.then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_are_read_back_in_the_order_they_were_appended() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let first = append_committed(&pool, &stream, Expected::NoStream, &[pages(10), pages(20)])
        .await
        .unwrap();
    let second = append_committed(&pool, &stream, Expected::Version(2), &[pages(30)])
        .await
        .unwrap();

    let events = read_stream(&pool, &stream, 0, 100).await.unwrap();
    assert_eq!(first, Appended::Written { version: 2 });
    assert_eq!(second, Appended::Written { version: 3 });
    assert_eq!(total(&events), [10, 20, 30]);
    assert_eq!(
        events.iter().map(|event| event.version).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(events[0].stream, stream);
    assert_eq!(events[0].event_type, "pages-read");
    assert_eq!(
        total(&read_stream(&pool, &stream, 2, 100).await.unwrap()),
        [30]
    );
    assert_eq!(
        total(&read_stream(&pool, &stream, 0, 2).await.unwrap()),
        [10, 20]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_at_a_version_the_stream_is_not_at_is_a_conflict_and_writes_nothing() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    append_committed(&pool, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();

    let stale = append_committed(&pool, &stream, Expected::NoStream, &[pages(1)]).await;
    let ahead = append_committed(&pool, &stream, Expected::Version(5), &[pages(2)]).await;
    let missing = append_committed(&pool, &book("emma"), Expected::Version(1), &[pages(3)]).await;

    assert!(matches!(
        stale,
        Err(AppendError::Conflict {
            expected: Expected::NoStream,
            actual: 1
        })
    ));
    assert!(matches!(
        ahead,
        Err(AppendError::Conflict {
            expected: Expected::Version(5),
            actual: 1
        })
    ));
    assert!(matches!(
        missing,
        Err(AppendError::Conflict { actual: 0, .. })
    ));
    assert!(stale.unwrap_err().should_retry());
    assert_eq!(total(&everything(&pool).await), [10]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflict_leaves_the_transaction_of_the_caller_usable() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    append_committed(&pool, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();

    let mut tx = pool.begin().await.unwrap();
    let conflict = append(&mut tx, &stream, Expected::NoStream, &[pages(1)]).await;
    let retried = append(&mut tx, &stream, Expected::Version(1), &[pages(20)]).await;
    tx.commit().await.unwrap();

    assert!(matches!(conflict, Err(AppendError::Conflict { .. })));
    assert_eq!(retried.unwrap(), Appended::Written { version: 2 });
    assert_eq!(total(&everything(&pool).await), [10, 20]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_appends_at_the_same_version_at_the_same_time_one_commits() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut first = pool.begin().await.unwrap();
    append(
        &mut first,
        &stream,
        Expected::NoStream,
        &[pages(1), pages(2)],
    )
    .await
    .unwrap();
    let second = tokio::spawn({
        let pool = pool.clone();
        let stream = stream.clone();
        async move {
            append_committed(
                &pool,
                &stream,
                Expected::NoStream,
                &[pages(7), pages(8), pages(9)],
            )
            .await
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    first.commit().await.unwrap();

    assert!(matches!(
        second.await.unwrap(),
        Err(AppendError::Conflict {
            expected: Expected::NoStream,
            actual: 2
        })
    ));
    assert_eq!(total(&everything(&pool).await), [1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_that_waited_for_one_that_rolled_back_is_written() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut first = pool.begin().await.unwrap();
    append(&mut first, &stream, Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    let second = tokio::spawn({
        let pool = pool.clone();
        let stream = stream.clone();
        async move { append_committed(&pool, &stream, Expected::NoStream, &[pages(7)]).await }
    });
    someone_waits_for_a_row_lock(&pool).await;
    first.rollback().await.unwrap();

    assert_eq!(
        second.await.unwrap().unwrap(),
        Appended::Written { version: 1 }
    );
    assert_eq!(total(&everything(&pool).await), [7]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_without_an_expectation_goes_after_whatever_is_there() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let first = append_committed(&pool, &stream, Expected::Any, &[pages(1)]).await;
    let second = append_committed(&pool, &stream, Expected::Any, &[pages(2), pages(3)]).await;

    assert_eq!(first.unwrap(), Appended::Written { version: 1 });
    assert_eq!(second.unwrap(), Appended::Written { version: 3 });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_events_appended_again_are_a_repeat_and_are_stored_once() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let events = [pages(10), pages(20)];

    let first = append_committed(&pool, &stream, Expected::NoStream, &events).await;
    let again = append_committed(&pool, &stream, Expected::NoStream, &events).await;
    let later = append_committed(&pool, &stream, Expected::Any, &events).await;

    assert_eq!(first.unwrap(), Appended::Written { version: 2 });
    assert_eq!(again.unwrap(), Appended::Repeated { version: 2 });
    assert_eq!(later.unwrap(), Appended::Repeated { version: 2 });
    assert_eq!(total(&everything(&pool).await), [10, 20]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_id_that_another_append_used_is_refused() {
    let db = database().await;
    let pool = db.pool().await;
    let used = pages(10);
    append_committed(
        &pool,
        &book("dune"),
        Expected::NoStream,
        std::slice::from_ref(&used),
    )
    .await
    .unwrap();

    let other_stream = append_committed(
        &pool,
        &book("emma"),
        Expected::NoStream,
        std::slice::from_ref(&used),
    )
    .await;
    let mixed = append_committed(
        &pool,
        &book("dune"),
        Expected::Version(1),
        &[pages(1), used.clone()],
    )
    .await;

    assert!(matches!(other_stream, Err(AppendError::EventIdReused(id)) if id == used.id));
    assert!(matches!(mixed, Err(AppendError::EventIdReused(id)) if id == used.id));
    assert!(!other_stream.unwrap_err().should_retry());
    assert_eq!(total(&everything(&pool).await), [10]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_rolls_back_with_the_transaction_of_the_caller() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut tx = pool.begin().await.unwrap();
    append(&mut tx, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();
    let seen_inside = read_stream(&mut *tx, &stream, 0, 100).await.unwrap();
    tx.rollback().await.unwrap();

    assert_eq!(total(&seen_inside), [10]);
    assert!(
        read_stream(&pool, &stream, 0, 100)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_everything_does_not_pass_a_transaction_that_is_still_open() {
    let db = database().await;
    let pool = db.pool().await;

    let mut slow = pool.begin().await.unwrap();
    append(&mut slow, &book("slow"), Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    append_committed(&pool, &book("fast"), Expected::NoStream, &[pages(2)])
        .await
        .unwrap();

    let while_open = everything(&pool).await;
    slow.commit().await.unwrap();
    let after = everything(&pool).await;
    let resumed = match while_open.last() {
        Some(last) => read_all(&pool, last.position, 1000).await.unwrap(),
        None => after.clone(),
    };

    assert!(while_open.is_empty());
    assert_eq!(total(&after), [1, 2]);
    assert_eq!(total(&resumed), [1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_events_of_a_transaction_are_read_together_in_the_order_the_transactions_began() {
    let db = database().await;
    let pool = db.pool().await;

    let mut older = pool.begin().await.unwrap();
    append(&mut older, &book("older"), Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    append_committed(&pool, &book("newer"), Expected::NoStream, &[pages(3)])
        .await
        .unwrap();
    append(
        &mut older,
        &book("older"),
        Expected::Version(1),
        &[pages(2)],
    )
    .await
    .unwrap();
    older.commit().await.unwrap();

    let mut one_by_one = Vec::new();
    let mut after = Position::START;
    while let Some(event) = read_all(&pool, after, 1).await.unwrap().pop() {
        after = event.position;
        one_by_one.push(event);
    }
    assert_eq!(total(&everything(&pool).await), [1, 2, 3]);
    assert_eq!(total(&one_by_one), [1, 2, 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_everything_in_pages_sees_each_event_once_and_each_stream_in_order() {
    let db = database().await;
    let pool = db.pool().await;
    let writers = (0..6).map(|writer| {
        let pool = pool.clone();
        tokio::spawn(async move {
            let stream = book(&format!("book-{}", writer % 3));
            let mut written = 0;
            while written < 20 {
                let mut tx = pool.begin().await.unwrap();
                match append(&mut tx, &stream, Expected::Any, &[pages(writer)]).await {
                    Ok(_) => {
                        tx.commit().await.unwrap();
                        written += 1;
                    }
                    Err(error) => assert!(error.should_retry(), "{error}"),
                }
            }
        })
    });
    let reader = tokio::spawn({
        let pool = pool.clone();
        async move {
            let mut seen: Vec<Recorded> = Vec::new();
            let mut after = Position::START;
            while seen.len() < 120 {
                let page = read_all(&pool, after, 7).await.unwrap();
                match page.last() {
                    Some(last) => after = last.position,
                    None => tokio::time::sleep(Duration::from_millis(5)).await,
                }
                seen.extend(page);
            }
            seen
        }
    });
    for writer in writers {
        writer.await.unwrap();
    }
    let seen = within("the reader to see 120 events", reader)
        .await
        .unwrap();

    assert_eq!(seen.len(), 120);
    assert!(
        seen.windows(2)
            .all(|pair| pair[0].position < pair[1].position)
    );
    for id in ["book-0", "book-1", "book-2"] {
        let versions: Vec<u64> = seen
            .iter()
            .filter(|event| event.stream.id == id)
            .map(|event| event.version)
            .collect();
        assert_eq!(versions, (1..=40).collect::<Vec<u64>>(), "{id}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_from_a_transaction_older_than_the_last_event_of_the_stream_goes_after_it() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut older = pool.begin().await.unwrap();
    append(&mut older, &book("emma"), Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    append_committed(&pool, &stream, Expected::NoStream, &[pages(2)])
        .await
        .unwrap();
    let appended = append(
        &mut older,
        &stream,
        Expected::Version(1),
        &[pages(3), pages(4)],
    )
    .await;
    let while_open = everything(&pool).await;
    older.commit().await.unwrap();

    let mut one_by_one = Vec::new();
    let mut after = Position::START;
    while let Some(event) = read_all(&pool, after, 1).await.unwrap().pop() {
        after = event.position;
        one_by_one.push((event.stream.id, event.version));
    }
    let in_order = [
        ("emma".to_owned(), 1),
        ("dune".to_owned(), 1),
        ("dune".to_owned(), 2),
        ("dune".to_owned(), 3),
    ];
    assert_eq!(appended.unwrap(), Appended::Written { version: 3 });
    assert!(while_open.is_empty());
    assert_eq!(one_by_one, in_order);
    assert_eq!(total(&everything(&pool).await), [1, 2, 3, 4]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_state_is_folded_from_the_events_of_its_stream() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let many: Vec<NewEvent> = (1..=1200).map(|_| pages(1)).collect();
    append_committed(&pool, &stream, Expected::NoStream, &many)
        .await
        .unwrap();

    let mut conn = pool.acquire().await.unwrap();
    let (read, version) = load(&mut conn, &stream, 0u32, |read, event| {
        read + event.payload::<PagesRead>().unwrap().pages
    })
    .await
    .unwrap();
    let (nothing, none) = load(&mut conn, &book("emma"), 0u32, |read, _| read + 1)
        .await
        .unwrap();

    assert_eq!((read, version), (1200, 1200));
    assert_eq!((nothing, none), (0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_keeps_its_id_its_metadata_and_the_time_of_the_database() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let event = pages(10)
        .with_metadata(&serde_json::json!({"reader": "ana"}))
        .unwrap();
    let id = event.id;

    let mut tx = pool.begin().await.unwrap();
    append(&mut tx, &stream, Expected::NoStream, &[event, pages(20)])
        .await
        .unwrap();
    let began: i64 = sqlx::query_scalar("SELECT (extract(epoch FROM now()) * 1000000)::bigint")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let stored = read_stream(&pool, &stream, 0, 100).await.unwrap();
    assert_eq!(stored[0].id, id);
    assert_eq!(stored[0].metadata["reader"], "ana");
    assert_eq!(stored[1].metadata, serde_json::json!({}));
    assert_eq!(since(stored[0].recorded_at), began);
    assert_eq!(since(stored[1].recorded_at), began);
    assert_eq!(
        Position::from_parts(stored[1].position.parts()),
        stored[1].position
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_of_no_events_writes_nothing_and_answers_the_version() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    append_committed(&pool, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();

    let nothing = append_committed(&pool, &stream, Expected::Version(1), &[]).await;

    assert_eq!(nothing.unwrap(), Appended::Written { version: 1 });
    assert_eq!(total(&everything(&pool).await), [10]);
}

async fn mark(conn: &mut sqlx::PgConnection, name: &str) {
    sqlx::query("INSERT INTO marker (name) VALUES ($1)")
        .bind(name)
        .execute(conn)
        .await
        .unwrap();
}

async fn a_batch_that_shares_an_event_with_an_open_append(
    other_commits: bool,
) -> (
    Result<Appended, AppendError>,
    Vec<String>,
    Vec<Recorded>,
    Vec<Recorded>,
    [NewEvent; 3],
) {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query("CREATE TABLE marker (name text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let ours = book("dune");
    let theirs = book("emma");
    let batch = [pages(1), pages(2), pages(3)];

    let mut other = pool.begin().await.unwrap();
    append(
        &mut other,
        &theirs,
        Expected::NoStream,
        std::slice::from_ref(&batch[1]),
    )
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    mark(&mut tx, "before").await;
    let appending = tokio::spawn({
        let ours = ours.clone();
        let batch = batch.clone();
        async move {
            let appended = append(&mut tx, &ours, Expected::NoStream, &batch).await;
            (tx, appended)
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    if other_commits {
        other.commit().await.unwrap();
    } else {
        other.rollback().await.unwrap();
    }
    let (mut tx, appended) = within("the append to end", appending).await.unwrap();
    mark(&mut tx, "after").await;
    tx.commit().await.unwrap();

    let markers = sqlx::query_scalar("SELECT name FROM marker ORDER BY name")
        .fetch_all(&pool)
        .await
        .unwrap();
    let stored_ours = read_stream(&pool, &ours, 0, 100).await.unwrap();
    let stored_theirs = read_stream(&pool, &theirs, 0, 100).await.unwrap();
    (appended, markers, stored_ours, stored_theirs, batch)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_refused_for_an_event_another_transaction_committed_writes_none_of_its_events() {
    let (appended, markers, ours, theirs, batch) =
        a_batch_that_shares_an_event_with_an_open_append(true).await;

    assert!(matches!(appended, Err(AppendError::EventIdReused(id)) if id == batch[1].id));
    assert_eq!(markers, ["after", "before"]);
    assert!(ours.is_empty());
    assert_eq!(
        theirs.iter().map(|event| event.id).collect::<Vec<_>>(),
        [batch[1].id]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_that_waited_for_a_shared_event_that_rolled_back_is_written_whole() {
    let (appended, markers, ours, theirs, batch) =
        a_batch_that_shares_an_event_with_an_open_append(false).await;

    assert_eq!(appended.unwrap(), Appended::Written { version: 3 });
    assert_eq!(markers, ["after", "before"]);
    assert_eq!(
        ours.iter()
            .map(|event| (event.version, event.id))
            .collect::<Vec<_>>(),
        batch
            .iter()
            .zip(1..)
            .map(|(event, version)| (version, event.id))
            .collect::<Vec<_>>()
    );
    assert!(theirs.is_empty());
}

tokio::task_local! {
    static STATEMENTS: std::sync::Arc<std::sync::atomic::AtomicUsize>;
}

struct CountStatements;

impl tracing::Subscriber for CountStatements {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() == "sqlx::query" {
            let _ = STATEMENTS.try_with(|count| {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            });
        }
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

async fn statements_of<T>(work: impl std::future::Future<Output = T>) -> (T, usize) {
    static COUNTING: std::sync::Once = std::sync::Once::new();
    COUNTING.call_once(|| tracing::subscriber::set_global_default(CountStatements).unwrap());
    let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let done = STATEMENTS.scope(count.clone(), work).await;
    (done, count.load(std::sync::atomic::Ordering::SeqCst))
}

async fn statements_of_an_append(
    pool: &PgPool,
    stream: &Stream,
    expected: Expected,
    events: &[NewEvent],
) -> (Appended, usize) {
    let mut tx = pool.begin().await.unwrap();
    let (appended, count) = statements_of(append(&mut tx, stream, expected, events)).await;
    tx.commit().await.unwrap();
    (appended.unwrap(), count)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_of_one_event_takes_one_statement_and_of_several_three() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let one = statements_of_an_append(&pool, &stream, Expected::NoStream, &[pages(1)]).await;
    let several = statements_of_an_append(
        &pool,
        &stream,
        Expected::Version(1),
        &[pages(2), pages(3), pages(4)],
    )
    .await;
    let after = statements_of_an_append(&pool, &stream, Expected::Any, &[pages(5)]).await;

    assert_eq!(one, (Appended::Written { version: 1 }, 1));
    assert_eq!(several, (Appended::Written { version: 4 }, 3));
    assert_eq!(after, (Appended::Written { version: 5 }, 1));
    assert_eq!(total(&everything(&pool).await), [1, 2, 3, 4, 5]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_of_several_events_without_a_transaction_is_written() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let mut conn = pool.acquire().await.unwrap();

    let first = append(
        &mut conn,
        &stream,
        Expected::NoStream,
        &[pages(1), pages(2)],
    )
    .await;
    let second = append(&mut conn, &stream, Expected::Version(2), &[pages(3)]).await;

    assert_eq!(first.unwrap(), Appended::Written { version: 2 });
    assert_eq!(second.unwrap(), Appended::Written { version: 3 });
    assert_eq!(total(&everything(&pool).await), [1, 2, 3]);
}

async fn holds_the_savepoint_of_an_append(conn: &mut sqlx::PgConnection) -> bool {
    sqlx::raw_sql("SAVEPOINT probe")
        .execute(&mut *conn)
        .await
        .unwrap();
    let held = sqlx::raw_sql("RELEASE SAVEPOINT outlast_append")
        .execute(&mut *conn)
        .await
        .is_ok();
    if !held {
        sqlx::raw_sql("ROLLBACK TO SAVEPOINT probe; RELEASE SAVEPOINT probe")
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    held
}

async fn an_append_without_an_expectation_that_loses_its_place(
    events: [NewEvent; 2],
    late: Vec<NewEvent>,
) -> (Appended, bool, Vec<u32>) {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut first = pool.begin().await.unwrap();
    append(&mut first, &stream, Expected::Any, &events)
        .await
        .unwrap();
    let second = tokio::spawn({
        let pool = pool.clone();
        let stream = stream.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            let appended = append(&mut tx, &stream, Expected::Any, &late).await;
            let held = holds_the_savepoint_of_an_append(&mut tx).await;
            tx.commit().await.unwrap();
            (appended.unwrap(), held)
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    first.commit().await.unwrap();
    let (appended, held) = within("the second append to end", second).await.unwrap();
    (appended, held, total(&everything(&pool).await))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_without_an_expectation_that_lost_its_place_goes_after_and_leaves_no_savepoint() {
    let (appended, held, stored) = an_append_without_an_expectation_that_loses_its_place(
        [pages(1), pages(2)],
        vec![pages(7), pages(8), pages(9)],
    )
    .await;

    assert_eq!(appended, Appended::Written { version: 5 });
    assert!(!held);
    assert_eq!(stored, [1, 2, 7, 8, 9]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_event_without_an_expectation_that_lost_its_place_goes_after() {
    let (appended, held, stored) =
        an_append_without_an_expectation_that_loses_its_place([pages(1), pages(2)], vec![pages(7)])
            .await;

    assert_eq!(appended, Appended::Written { version: 3 });
    assert!(!held);
    assert_eq!(stored, [1, 2, 7]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_whose_append_was_dropped_while_it_waited_leaves_no_gap_when_the_caller_commits() {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query("CREATE TABLE marker (name text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let ours = book("dune");
    let theirs = book("emma");
    let batch = [pages(1), pages(2), pages(3)];

    let mut other = pool.begin().await.unwrap();
    append(
        &mut other,
        &theirs,
        Expected::NoStream,
        std::slice::from_ref(&batch[1]),
    )
    .await
    .unwrap();
    let (drop_it, dropped) = tokio::sync::oneshot::channel::<()>();
    let (was_dropped, has_dropped) = tokio::sync::oneshot::channel::<()>();
    let (go_on, gone_on) = tokio::sync::oneshot::channel::<()>();
    let appending = tokio::spawn({
        let pool = pool.clone();
        let ours = ours.clone();
        let batch = batch.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            mark(&mut tx, "before").await;
            tokio::select! {
                _ = append(&mut tx, &ours, Expected::NoStream, &batch) => {
                    panic!("the append ended before it was dropped")
                }
                _ = dropped => {}
            }
            was_dropped.send(()).unwrap();
            gone_on.await.unwrap();
            let marked = sqlx::query("INSERT INTO marker (name) VALUES ('after')")
                .execute(&mut *tx)
                .await
                .is_ok();
            tx.commit().await.unwrap();
            marked
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    drop_it.send(()).unwrap();
    within("the append to be dropped", has_dropped)
        .await
        .unwrap();
    other.commit().await.unwrap();
    go_on.send(()).unwrap();
    let marked = within("the caller to commit", appending).await.unwrap();

    let markers: Vec<String> = sqlx::query_scalar("SELECT name FROM marker")
        .fetch_all(&pool)
        .await
        .unwrap();
    let versions: Vec<u64> = read_stream(&pool, &ours, 0, 100)
        .await
        .unwrap()
        .iter()
        .map(|event| event.version)
        .collect();
    assert!(!marked);
    assert!(markers.is_empty());
    assert!(
        versions.is_empty(),
        "the stream holds versions {versions:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_refused_without_a_transaction_writes_none_of_its_events() {
    let db = database().await;
    let pool = db.pool().await;
    let ours = book("dune");
    let theirs = book("emma");
    let batch = [pages(1), pages(2), pages(3)];

    let mut other = pool.begin().await.unwrap();
    append(
        &mut other,
        &theirs,
        Expected::NoStream,
        std::slice::from_ref(&batch[1]),
    )
    .await
    .unwrap();
    let appending = tokio::spawn({
        let pool = pool.clone();
        let ours = ours.clone();
        let batch = batch.clone();
        async move {
            let mut conn = pool.acquire().await.unwrap();
            append(&mut conn, &ours, Expected::NoStream, &batch).await
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    other.commit().await.unwrap();
    let appended = within("the append to end", appending).await.unwrap();

    assert!(matches!(appended, Err(AppendError::EventIdReused(id)) if id == batch[1].id));
    assert!(read_stream(&pool, &ours, 0, 100).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_in_a_repeatable_read_transaction_that_lost_its_place_answers_the_database_error() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT 1")
        .execute(&mut *tx)
        .await
        .unwrap();
    append_committed(&pool, &stream, Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    let appended = append(&mut tx, &stream, Expected::Any, &[pages(2), pages(3)]).await;
    let usable = sqlx::query("SELECT 1").execute(&mut *tx).await.is_ok();
    tx.commit().await.unwrap();

    assert!(matches!(
        appended,
        Err(AppendError::Database(sqlx::Error::Database(ref error)))
            if error.code().as_deref() == Some("23505")
    ));
    assert!(usable);
    assert_eq!(total(&everything(&pool).await), [1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_event_in_a_repeatable_read_transaction_that_lost_its_place_aborts_the_transaction() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT 1")
        .execute(&mut *tx)
        .await
        .unwrap();
    append_committed(&pool, &stream, Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    let appended = append(&mut tx, &stream, Expected::Any, &[pages(2)]).await;
    let usable = sqlx::query("SELECT 1").execute(&mut *tx).await.is_ok();
    tx.rollback().await.unwrap();

    assert!(matches!(
        appended,
        Err(AppendError::Database(sqlx::Error::Database(ref error)))
            if error.code().as_deref() == Some("40001")
    ));
    assert!(!usable);
    assert_eq!(total(&everything(&pool).await), [1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_in_a_serializable_transaction_that_lost_its_place_to_another_leaves_the_transaction_usable()
 {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query("CREATE TABLE marker (name text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let stream = book("dune");
    let serializable = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE";

    let mut other = pool.begin().await.unwrap();
    sqlx::raw_sql(serializable)
        .execute(&mut *other)
        .await
        .unwrap();
    append(&mut other, &stream, Expected::Any, &[pages(1), pages(2)])
        .await
        .unwrap();
    let appending = tokio::spawn({
        let pool = pool.clone();
        let stream = stream.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            sqlx::raw_sql(serializable).execute(&mut *tx).await.unwrap();
            let appended = append(&mut tx, &stream, Expected::Any, &[pages(3), pages(4)]).await;
            let marked = sqlx::query("INSERT INTO marker (name) VALUES ('after')")
                .execute(&mut *tx)
                .await
                .is_ok();
            let committed = tx.commit().await.is_ok();
            (appended, marked, committed)
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    other.commit().await.unwrap();
    let (appended, marked, committed) = within("the append to end", appending).await.unwrap();

    let markers: Vec<String> = sqlx::query_scalar("SELECT name FROM marker")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(matches!(
        appended,
        Err(AppendError::Database(sqlx::Error::Database(ref error)))
            if error.code().as_deref() == Some("40001")
    ));
    assert!(marked);
    assert!(committed);
    assert_eq!(markers, ["after"]);
    assert_eq!(total(&everything(&pool).await), [1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_of_several_events_without_a_transaction_takes_two_statements() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let mut conn = pool.acquire().await.unwrap();

    let (appended, count) = statements_of(append(
        &mut conn,
        &stream,
        Expected::NoStream,
        &[pages(1), pages(2)],
    ))
    .await;

    assert_eq!(appended.unwrap(), Appended::Written { version: 2 });
    assert_eq!(count, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_in_a_transaction_begun_outside_sqlx_that_lost_its_place_goes_after_and_leaves_it_usable()
 {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::query("CREATE TABLE marker (name text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let stream = book("dune");
    let taken = book("taken");
    append_committed(&pool, &taken, Expected::NoStream, &[pages(1)])
        .await
        .unwrap();

    let mut first = pool.begin().await.unwrap();
    append(&mut first, &stream, Expected::Any, &[pages(1)])
        .await
        .unwrap();
    let second = tokio::spawn({
        let pool = pool.clone();
        let stream = stream.clone();
        let taken = taken.clone();
        async move {
            let mut conn = pool.acquire().await.unwrap();
            sqlx::raw_sql("BEGIN").execute(&mut *conn).await.unwrap();
            let appended = append(&mut conn, &stream, Expected::Any, &[pages(7), pages(8)]).await;
            let conflicted =
                append(&mut conn, &taken, Expected::NoStream, &[pages(5), pages(6)]).await;
            let held = holds_the_savepoint_of_an_append(&mut conn).await;
            let marked = sqlx::query("INSERT INTO marker (name) VALUES ('after')")
                .execute(&mut *conn)
                .await
                .is_ok();
            sqlx::raw_sql("COMMIT").execute(&mut *conn).await.unwrap();
            (appended, conflicted, held, marked)
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    first.commit().await.unwrap();
    let (appended, conflicted, held, marked) =
        within("the second append to end", second).await.unwrap();

    let markers: Vec<String> = sqlx::query_scalar("SELECT name FROM marker")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(appended.unwrap(), Appended::Written { version: 3 });
    assert!(matches!(conflicted, Err(AppendError::Conflict { .. })));
    assert!(!held);
    assert!(marked);
    assert_eq!(markers, ["after"]);
    assert_eq!(
        total(&read_stream(&pool, &stream, 0, 100).await.unwrap()),
        [1, 7, 8]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_whose_append_was_dropped_after_its_insert_is_whole_when_the_caller_commits() {
    let db = database().await;
    let pool = db.pool().await;
    sqlx::raw_sql(
        "CREATE TABLE marker (name text NOT NULL); \
         CREATE FUNCTION slow_insert() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$; \
         CREATE TRIGGER slow_insert AFTER INSERT ON outlast_event \
           FOR EACH STATEMENT EXECUTE FUNCTION slow_insert()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let stream = book("dune");

    let mut tx = pool.begin().await.unwrap();
    mark(&mut tx, "before").await;
    let batch = [pages(1), pages(2), pages(3)];
    tokio::select! {
        _ = append(&mut tx, &stream, Expected::NoStream, &batch) => {
            panic!("the append ended before it was dropped")
        }
        _ = tokio::time::sleep(std::time::Duration::from_millis(300)) => {}
    }
    let held = holds_the_savepoint_of_an_append(&mut tx).await;
    mark(&mut tx, "after").await;
    tx.commit().await.unwrap();

    let mut markers: Vec<String> = sqlx::query_scalar("SELECT name FROM marker")
        .fetch_all(&pool)
        .await
        .unwrap();
    markers.sort();
    let versions: Vec<u64> = read_stream(&pool, &stream, 0, 100)
        .await
        .unwrap()
        .iter()
        .map(|event| event.version)
        .collect();
    assert!(held);
    assert_eq!(markers, ["after", "before"]);
    assert_eq!(versions, [1, 2, 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_append_on_a_connection_that_began_on_an_empty_store_reads_no_more_than_its_stream_once_the_store_grows()
 {
    let db = database().await;
    let pool = db.pool().await;
    let mut conn = pool.acquire().await.unwrap();
    for i in 0..8 {
        let mut tx = sqlx::Acquire::begin(&mut *conn).await.unwrap();
        append(
            &mut tx,
            &book(&format!("early-{i}")),
            Expected::NoStream,
            &[pages(1)],
        )
        .await
        .unwrap();
        append(
            &mut tx,
            &book(&format!("early-pair-{i}")),
            Expected::NoStream,
            &[pages(1), pages(2)],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    sqlx::query(
        "INSERT INTO outlast_event (stream_kind, stream_id, version, event_id, event_type, payload, metadata) \
         SELECT 'book', 'filler-' || g, 1, gen_random_uuid(), 'pages-read', '{}', '{}' \
         FROM generate_series(1, 20000) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut tx = sqlx::Acquire::begin(&mut *conn).await.unwrap();
    append(&mut tx, &book("late"), Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    append(
        &mut tx,
        &book("late-pair"),
        Expected::NoStream,
        &[pages(1), pages(2)],
    )
    .await
    .unwrap();
    read_stream(&mut *tx, &book("early-1"), 0, 10)
        .await
        .unwrap();
    let scans: i64 = sqlx::query_scalar(
        "SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relname = 'outlast_event'",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(scans, 0);
}

fn event_of(writer: u32, round: u32, part: u32) -> NewEvent {
    pages(writer * 1000 + round * 10 + part).with_id(uuid::Uuid::from_u128(
        u128::from(writer * 1000 + round * 10 + part) + 1,
    ))
}

async fn write_rounds(pool: PgPool, stream: Stream, writer: u32, rounds: u32) -> Vec<u32> {
    let mut committed = Vec::new();
    for round in 0..rounds {
        let size = 1 + (writer + round) % 3;
        let events: Vec<NewEvent> = (0..size)
            .map(|part| event_of(writer, round, part))
            .collect();
        let checks_version = writer.is_multiple_of(2);
        loop {
            let mut tx = pool.begin().await.unwrap();
            append(
                &mut tx,
                &book(&format!("own-{writer}")),
                Expected::Any,
                &[pages(writer * 1000 + round * 10)],
            )
            .await
            .unwrap();
            let expected = if checks_version {
                let seen = read_stream(&mut *tx, &stream, 0, 10_000).await.unwrap();
                Expected::Version(seen.last().map_or(0, |event| event.version))
            } else {
                Expected::Any
            };
            match append(&mut tx, &stream, expected, &events).await {
                Ok(Appended::Written { .. }) => {}
                Err(error) if error.should_retry() => {
                    tx.rollback().await.unwrap();
                    continue;
                }
                other => panic!("writer {writer} round {round}: {other:?}"),
            }
            if round % 5 == 4 {
                tx.rollback().await.unwrap();
                break;
            }
            tx.commit().await.unwrap();
            committed.extend((0..size).map(|part| writer * 1000 + round * 10 + part));
            let again = append_committed(&pool, &stream, Expected::Any, &events)
                .await
                .unwrap();
            assert!(matches!(again, Appended::Repeated { .. }), "{again:?}");
            break;
        }
    }
    committed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_writers_in_many_processes_leave_one_stream_whole_and_read_all_passes_none_of_their_events()
 {
    let db = database().await;
    let processes = [
        db.pool().await,
        db.pool().await,
        db.pool().await,
        db.pool().await,
    ];
    let stream = book("shared");
    let writers: u32 = 16;
    let rounds: u32 = 15;

    let reader = tokio::spawn({
        let pool = processes[0].clone();
        async move {
            let mut seen = Vec::new();
            let mut from = Position::START;
            for _ in 0..200 {
                let page = read_all(&pool, from, 7).await.unwrap();
                if let Some(last) = page.last() {
                    from = last.position;
                }
                seen.extend(page);
                tokio::task::yield_now().await;
            }
            seen
        }
    });
    let tasks: Vec<_> = (0..writers)
        .map(|writer| {
            tokio::spawn(write_rounds(
                processes[writer as usize % processes.len()].clone(),
                stream.clone(),
                writer,
                rounds,
            ))
        })
        .collect();
    let mut committed = Vec::new();
    for task in tasks {
        committed.extend(within("a writer to finish", task).await.unwrap());
    }
    let seen_while_writing = reader.await.unwrap();

    let stored = read_stream(&processes[0], &stream, 0, 10_000)
        .await
        .unwrap();
    let versions: Vec<u64> = stored.iter().map(|event| event.version).collect();
    assert_eq!(versions, (1..=committed.len() as u64).collect::<Vec<_>>());
    let mut written = total(&stored);
    for writer in 0..writers {
        let own: Vec<u32> = written
            .iter()
            .copied()
            .filter(|value| value / 1000 == writer)
            .collect();
        let mut sorted = own.clone();
        sorted.sort_unstable();
        assert_eq!(
            own, sorted,
            "the events of writer {writer} are out of order"
        );
    }
    written.sort_unstable();
    committed.sort_unstable();
    assert_eq!(written, committed);

    let mut all = Vec::new();
    let mut from = Position::START;
    loop {
        let page = read_all(&processes[1], from, 7).await.unwrap();
        let Some(last) = page.last() else { break };
        from = last.position;
        all.extend(page);
    }
    let shared: Vec<Recorded> = all
        .iter()
        .filter(|event| event.stream == stream)
        .cloned()
        .collect();
    assert_eq!(shared, stored);
    assert_eq!(
        seen_while_writing.as_slice(),
        &all[..seen_while_writing.len()]
    );
}

fn since(recorded_at: std::time::SystemTime) -> i64 {
    let elapsed = recorded_at.duration_since(std::time::UNIX_EPOCH).unwrap();
    i64::try_from(elapsed.as_micros()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_recorded_before_1970_keeps_its_time() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = Stream::new("book", "old");
    let mut conn = pool.acquire().await.unwrap();
    append(&mut conn, &stream, Expected::Any, &[pages(1)])
        .await
        .unwrap();
    sqlx::query("UPDATE outlast_event SET recorded_at = '1969-12-31 23:59:58.999999+00'")
        .execute(&pool)
        .await
        .unwrap();

    let stored = read_stream(&pool, &stream, 0, 1).await.unwrap();

    assert_eq!(
        stored[0].recorded_at,
        std::time::UNIX_EPOCH - Duration::from_micros(1_000_001)
    );
}

#[test]
fn an_event_for_a_test_of_a_projection_needs_no_database() {
    let event = pages(7);
    let id = event.id;

    let recorded = Recorded::new(Stream::new("book", "dune"), 3, event);

    assert_eq!((recorded.id, recorded.version), (id, 3));
    assert_eq!(recorded.payload::<PagesRead>().unwrap().pages, 7);
}
