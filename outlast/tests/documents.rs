use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use outlast::outbox::{Notifier, publish};
use outlast::projection::Part;
use outlast_testkit::{Postgres, eventually, within};
use sqlx::PgPool;
use sqlx::postgres::PgListener;

const PAGES: [(&str, &str); 6] = [
    ("outlast_outbox", include_str!("../docs/outbox.md")),
    ("outlast_inbox", include_str!("../docs/inbox.md")),
    ("outlast_deadline", include_str!("../docs/deadline.md")),
    ("outlast_saga", include_str!("../docs/saga.md")),
    ("outlast_event", include_str!("../docs/events.md")),
    ("outlast_projection", include_str!("../docs/projection.md")),
];

async fn database() -> Postgres {
    Postgres::start(outlast::migrations().into_iter().map(|m| m.sql)).await
}

fn spans(text: &str) -> impl Iterator<Item = &str> {
    text.split('`').skip(1).step_by(2)
}

fn section<'a>(page: &'a str, heading: &str) -> &'a str {
    let (_, after) = page
        .split_once(&format!("\n## {heading}\n"))
        .unwrap_or_else(|| panic!("no section {heading}"));
    after.split("\n## ").next().unwrap()
}

#[tokio::test]
async fn each_page_lists_the_columns_that_the_migrations_create_with_their_types() {
    let db = database().await;
    let pool = db.pool().await;
    for (table, page) in PAGES {
        let created: Vec<(String, String)> = sqlx::query_as(
            "SELECT attname::text, \
                    replace(format_type(atttypid, atttypmod), 'timestamp with time zone', 'timestamptz') \
             FROM pg_attribute \
             WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped \
             ORDER BY attname::text",
        )
        .bind(table)
        .fetch_all(&pool)
        .await
        .unwrap();
        let section = section(page, "The table");
        let mut listed: Vec<(String, String)> = section
            .lines()
            .filter(|line| line.starts_with("| `"))
            .flat_map(|line| {
                let mut cells = line.split('|').skip(1);
                let (names, kind) = (cells.next().unwrap(), cells.next().unwrap());
                let kind = spans(kind).next().unwrap_or("no type");
                spans(names).map(move |name| (name.to_owned(), kind.to_owned()))
            })
            .collect();
        listed.sort();
        assert_eq!(listed, created, "{table}");
        assert!(spans(section).next() == Some(table), "{table} is not named");
    }
}

#[tokio::test]
async fn the_readme_names_every_table_that_the_migrations_create() {
    let db = database().await;
    let pool = db.pool().await;
    let created: Vec<String> = sqlx::query_scalar(
        "SELECT tablename::text FROM pg_tables WHERE schemaname = 'public' ORDER BY 1",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut known: Vec<&str> = PAGES.iter().map(|(table, _)| *table).collect();
    known.sort_unstable();
    assert_eq!(created, known);
    for table in created {
        assert!(include_str!("../README.md").contains(&format!("`{table}`")));
    }
}

#[tokio::test]
async fn the_migrations_create_only_tables_with_their_columns_and_indexes() {
    let db = database().await;
    let pool = db.pool().await;
    let others: Vec<String> = sqlx::query_scalar(
        "WITH made AS ( \
             SELECT 'relation ' || relname AS what, oid FROM pg_class WHERE relkind NOT IN ('r', 'i', 't') \
                 AND NOT EXISTS (SELECT 1 FROM pg_depend \
                                 WHERE classid = 'pg_class'::regclass AND objid = pg_class.oid AND deptype = 'i') \
             UNION ALL SELECT 'routine ' || proname, oid FROM pg_proc \
             UNION ALL SELECT 'trigger ' || tgname, oid FROM pg_trigger WHERE NOT tgisinternal \
             UNION ALL SELECT 'event trigger ' || evtname, oid FROM pg_event_trigger \
             UNION ALL SELECT 'extension ' || extname, oid FROM pg_extension \
             UNION ALL SELECT 'schema ' || nspname, oid FROM pg_namespace \
             UNION ALL SELECT 'rule ' || rulename, oid FROM pg_rewrite \
             UNION ALL SELECT 'policy ' || polname, oid FROM pg_policy \
             UNION ALL SELECT 'type ' || typname, oid FROM pg_type WHERE typtype <> 'c' AND typcategory <> 'A' \
         ) SELECT what FROM made WHERE oid >= 16384 ORDER BY what",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(others, Vec::<String>::new());
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}

fn is_a_test(source: &str, name: &str) -> bool {
    let lines: Vec<&str> = source.lines().map(str::trim).collect();
    lines.iter().enumerate().any(|(at, line)| {
        line.split_once("fn ")
            .is_some_and(|(_, rest)| rest.split('(').next() == Some(name))
            && lines[..at]
                .iter()
                .rev()
                .take_while(|line| line.starts_with("#["))
                .any(|line| line.contains("test"))
    })
}

fn named_tests(line: &str) -> Vec<(String, String)> {
    let mut file = None;
    let mut named = Vec::new();
    for span in spans(line) {
        if span.ends_with(".rs") {
            file = Some(span.trim_start_matches("outlast/"));
        } else if let Some(file) = file
            && span.matches('_').count() >= 2
            && span
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            named.push((file.to_owned(), span.to_owned()));
        }
    }
    named
}

fn missing(page: &str) -> Vec<(String, String)> {
    page.lines()
        .flat_map(named_tests)
        .filter(|(file, name)| {
            std::fs::read_to_string(root().join("outlast").join(file))
                .map_or(true, |source| !is_a_test(&source, name))
        })
        .collect()
}

#[test]
fn every_test_that_a_document_names_exists_in_the_file_it_names() {
    let mut pages = vec![
        "outlast/GUARANTEES.md".to_owned(),
        "outlast/LIMITS.md".to_owned(),
    ];
    for part in [
        "outbox",
        "inbox",
        "deadline",
        "saga",
        "events",
        "projection",
        "relay",
    ] {
        pages.push(format!("outlast/docs/{part}.md"));
    }
    for model in ["outbox", "deadline", "saga", "events"] {
        pages.push(format!("verification/{model}/README.md"));
    }
    for page in pages {
        let text = std::fs::read_to_string(root().join(&page)).unwrap();
        assert_eq!(missing(&text), [], "{page}");
    }
}

#[test]
fn every_guarantee_names_a_test() {
    let mut rows = 0;
    let mut in_guarantees = false;
    for line in include_str!("../GUARANTEES.md").lines() {
        if !line.starts_with('|') {
            in_guarantees = false;
        } else if line.starts_with("| Guarantee |") {
            assert!(line.ends_with("| Test |"), "{line}");
            in_guarantees = true;
        } else if in_guarantees && !line.starts_with("| ---") {
            assert!(!named_tests(line).is_empty(), "no test: {line}");
            rows += 1;
        }
    }
    assert!(rows > 50, "{rows} guarantees were read");
}

#[test]
fn a_name_without_its_test_is_missing() {
    let real = "`tests/documents.rs`: `a_name_without_its_test_is_missing`";
    let helper = "`tests/documents.rs`: `named_tests_of_a_line`, `every_guarantee_names_no_test`";
    let elsewhere = "`tests/readme.rs`: `a_name_without_its_test_is_missing`";
    assert_eq!(missing(real), []);
    assert_eq!(missing(helper).len(), 2);
    assert_eq!(missing(elsewhere).len(), 1);
}

async fn key_is_free(pool: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT pg_try_advisory_xact_lock(hashtextextended('outlast_outbox:wallet-1', 0))",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn an_open_publish_holds_the_documented_lock_of_its_key() {
    let db = database().await;
    let pool = db.pool().await;
    let mut open = pool.begin().await.unwrap();
    publish(&mut *open, "wallet-1", "note", "1").await.unwrap();

    let while_open = key_is_free(&pool).await;
    open.commit().await.unwrap();

    assert!(!while_open);
    assert!(key_is_free(&pool).await);
}

#[tokio::test]
async fn a_notifier_notifies_the_documented_channel_and_wake_on_notify_listens_there() {
    let db = database().await;
    let pool = db.pool().await;
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen("outlast_outbox").await.unwrap();
    Notifier::new(pool.clone()).notify();
    let heard = within("the notify", listener.recv()).await.unwrap();
    assert_eq!(heard.payload(), "");

    let listening = tokio::spawn({
        let pool = pool.clone();
        let dispatcher = outlast::outbox::Dispatcher::new(
            pool.clone(),
            Nowhere,
            outlast::outbox::DispatcherConfig::default(),
        );
        async move {
            outlast::outbox::wake_on_notify(&pool, dispatcher.wake(), std::future::pending()).await
        }
    });
    eventually("wake_on_notify to listen on the channel", || async {
        let listens: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE query = 'LISTEN \"outlast_outbox\"'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        (listens == 2).then_some(())
    })
    .await;
    listening.abort();
}

struct Nowhere;

impl outlast::outbox::Transport for Nowhere {
    fn kinds(&self) -> Vec<String> {
        Vec::new()
    }

    async fn send(&self, _: &outlast::outbox::Message) -> Result<(), outlast::outbox::BoxError> {
        Ok(())
    }
}

#[test]
fn the_parts_of_a_projection_keep_their_documented_names() {
    let names: Vec<String> = Part::every(3)
        .iter()
        .map(|part| part.name_of("pages"))
        .collect();
    assert_eq!(names, ["pages/0-of-3", "pages/1-of-3", "pages/2-of-3"]);
}

#[tokio::test]
async fn a_deadline_notifier_sends_an_empty_payload_on_the_documented_channel() {
    let db = database().await;
    let pool = db.pool().await;
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen("outlast_deadline").await.unwrap();
    outlast::deadline::Notifier::new(pool.clone()).notify();
    let heard = within("the deadline notification", listener.recv())
        .await
        .unwrap();
    assert_eq!(heard.channel(), outlast::deadline::CHANNEL);
    assert_eq!(heard.payload(), "");
}

#[test]
fn the_names_that_outlast_stores_or_sends_are_listed() {
    let section = section(
        include_str!("../GUARANTEES.md"),
        "The names outlast stores and sends",
    );
    let listed: BTreeSet<&str> = section
        .lines()
        .filter(|line| line.starts_with("| `"))
        .filter_map(|line| spans(line).next())
        .collect();
    assert_eq!(
        listed,
        BTreeSet::from([
            "durably-saga:<kind>",
            "outlast_outbox:<key>",
            "outlast_deadline",
            "outlast_outbox",
            "<name>/<index>-of-<parts>",
        ])
    );
}
