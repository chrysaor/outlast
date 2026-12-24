#![cfg(unix)]

use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex};

use outlast::deadline::{
    self, BoxError, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig, schedule,
};
use outlast::outbox::{self, Dispatcher, DispatcherConfig, Message, Transport, publish};
use outlast_testkit::Postgres;
use sqlx::{ConnectOptions, PgConnection, PgPool};

const EFFECT: &str = "CREATE TABLE effect (note text NOT NULL)";
const SIGABRT: i32 = 6;

#[derive(Clone, Default)]
struct Healthy(Arc<Mutex<Vec<String>>>);

impl DeadlineHandler for Healthy {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO effect (note) VALUES ($1)")
            .bind(deadline.payload::<String>()?)
            .execute(conn)
            .await?;
        Ok(())
    }
}

impl Transport for Healthy {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        self.0.lock().unwrap().push(message.payload()?);
        Ok(())
    }
}

fn worker_built_with_abort() -> PathBuf {
    let built = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned()))
        .args(["build", "--locked", "--message-format", "json"])
        .args(["--manifest-path"])
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../outlast-abort/Cargo.toml"
        ))
        .env("CARGO_PROFILE_DEV_PANIC", "abort")
        .output()
        .expect("cargo runs");
    assert!(
        built.status.success(),
        "{}",
        String::from_utf8_lossy(&built.stderr)
    );
    String::from_utf8(built.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find_map(|line| line["executable"].as_str().map(PathBuf::from))
        .expect("cargo names the program it built")
}

fn aborts(program: &PathBuf, worker: &str, pool: &PgPool) -> (Option<i32>, String) {
    let ended = Command::new(program)
        .arg(worker)
        .env(
            "DATABASE_URL",
            pool.connect_options().to_url_lossy().as_str(),
        )
        .output()
        .unwrap();
    (
        ended.status.signal(),
        String::from_utf8_lossy(&ended.stderr).into_owned(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_built_to_abort_ends_at_the_first_panic_and_its_rows_wait_for_their_leases() {
    let db = Postgres::start(outlast::migrations().iter().map(|m| m.sql).chain([EFFECT])).await;
    let pool = db.pool().await;
    schedule(&pool, "note", &"a", std::time::Duration::ZERO)
        .await
        .unwrap();
    publish(&pool, "k", "note", &"a").await.unwrap();
    let program = tokio::task::spawn_blocking(worker_built_with_abort)
        .await
        .unwrap();
    let healthy = Healthy::default();
    let worker = DeadlineWorker::new(pool.clone(), healthy.clone(), WorkerConfig::default());
    let dispatcher = Dispatcher::new(pool.clone(), healthy.clone(), DispatcherConfig::default());

    let handler = aborts(&program, "deadline", &pool);
    let transport = aborts(&program, "outbox", &pool);

    assert_eq!(handler.0, Some(SIGABRT), "{}", handler.1);
    assert!(handler.1.contains("the handler panicked"), "{}", handler.1);
    assert_eq!(transport.0, Some(SIGABRT), "{}", transport.1);
    assert!(
        transport.1.contains("the transport panicked"),
        "{}",
        transport.1
    );
    for table in ["outlast_deadline", "outlast_outbox"] {
        let kept: (i32, bool, Option<String>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT attempts, lease_until > now(), last_error FROM {table}"
        )))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(kept, (1, true, None), "{table}");
    }
    assert_eq!(worker.run_once().await.unwrap(), None);
    assert_eq!(dispatcher.run_once().await.unwrap(), None);

    sqlx::raw_sql(
        "UPDATE outlast_deadline SET lease_until = now() - interval '1 minute'; \
         UPDATE outlast_outbox SET lease_until = now() - interval '1 minute'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let ran = worker.run_once().await.unwrap();
    let sent = dispatcher.run_once().await.unwrap();

    assert!(matches!(ran, Some(deadline::Outcome::Completed(_))));
    assert!(matches!(sent, Some(outbox::Outcome::Delivered(_))));
    let effects: Vec<String> = sqlx::query_scalar("SELECT note FROM effect")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, ["a"]);
    assert_eq!(*healthy.0.lock().unwrap(), ["a"]);
}
