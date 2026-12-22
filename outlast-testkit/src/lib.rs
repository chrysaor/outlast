//! PostgreSQL in a container for the integration tests of the outlast crates.

use std::future::Future;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const READY: &str = "database system is ready to accept connections";
const IMAGE: &str =
    "18.7-alpine3.24@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71";

const PATIENCE: Duration = Duration::from_secs(20);

/// One PostgreSQL server with the given migrations applied, removed on drop.
///
/// The server runs the official `postgres` image at the tag that
/// `OUTLAST_POSTGRES` names, such as `13.23-alpine3.22`, or at the pinned
/// PostgreSQL 18.7 when it is not set.
pub struct Postgres {
    _container: ContainerAsync<GenericImage>,
    url: String,
}

impl Postgres {
    /// Starts a server and applies `migrations` in order.
    pub async fn start(migrations: impl IntoIterator<Item = &'static str>) -> Postgres {
        Postgres::start_with(migrations, &[]).await
    }

    /// Starts a server with each `(name, value)` of `settings` given as
    /// `-c name=value` on its command line, and applies `migrations` in
    /// order.
    pub async fn start_with(
        migrations: impl IntoIterator<Item = &'static str>,
        settings: &[(&str, &str)],
    ) -> Postgres {
        let mut command = vec!["postgres".to_owned()];
        for (name, value) in settings {
            command.push("-c".to_owned());
            command.push(format!("{name}={value}"));
        }
        let tag = std::env::var("OUTLAST_POSTGRES")
            .ok()
            .filter(|tag| !tag.is_empty())
            .unwrap_or_else(|| IMAGE.to_owned());
        let container = GenericImage::new("postgres", &tag)
            .with_wait_for(WaitFor::message_on_stderr(READY))
            .with_wait_for(WaitFor::message_on_stdout(READY))
            .with_mapped_port(free_port(), 5432.tcp())
            .with_env_var("POSTGRES_HOST_AUTH_METHOD", "trust")
            .with_cmd(command)
            .start()
            .await
            .expect("postgres container starts");
        let host = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("container port");
        let db = Postgres {
            _container: container,
            url: format!("postgres://postgres@{host}:{port}/postgres"),
        };
        let pool = db.pool().await;
        for sql in migrations {
            sqlx::raw_sql(sql)
                .execute(&pool)
                .await
                .expect("migration applies");
        }
        pool.close().await;
        db
    }

    /// A new pool, as one process of a service would hold.
    pub async fn pool(&self) -> PgPool {
        PgPoolOptions::new()
            .max_connections(8)
            .connect(&self.url)
            .await
            .expect("pool connects")
    }
}

/// The plan that PostgreSQL makes for `sql` when it does not know the
/// values of its parameters, as `EXPLAIN` prints it, one line of the plan
/// for each line. `values` holds one value for each parameter of `sql`, in
/// order, written as SQL; the plan does not depend on them.
///
/// It prepares `sql` on one connection with `plan_cache_mode` set to
/// `force_generic_plan`, which every PostgreSQL from 12 has, where
/// `EXPLAIN (GENERIC_PLAN)` needs 16.
pub async fn generic_plan(pool: &PgPool, sql: &str, values: &str) -> String {
    use sqlx::Row;
    let mut conn = pool.acquire().await.expect("connection");
    sqlx::raw_sql("SET plan_cache_mode = force_generic_plan")
        .execute(&mut *conn)
        .await
        .expect("plan_cache_mode is set");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "PREPARE outlast_generic_plan AS {sql}"
    )))
    .execute(&mut *conn)
    .await
    .expect("the statement prepares");
    let plan = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "EXPLAIN EXECUTE outlast_generic_plan({values})"
    )))
    .fetch_all(&mut *conn)
    .await
    .expect("the plan is explained")
    .iter()
    .map(|row| row.get::<String, _>(0))
    .collect::<Vec<_>>()
    .join("\n");
    sqlx::raw_sql("DEALLOCATE outlast_generic_plan; RESET plan_cache_mode")
        .execute(&mut *conn)
        .await
        .expect("the statement is deallocated");
    plan
}

/// Polls `probe` every 20 ms until it returns `Some`, and panics with `what`
/// after 20 seconds.
pub async fn eventually<T, F, Fut>(what: &str, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Awaits `future`, and panics with `what` after 20 seconds.
pub async fn within<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(PATIENCE, future)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

fn free_port() -> u16 {
    static PICKED: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    loop {
        let turn = PICKED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let offset = std::process::id().wrapping_mul(7919).wrapping_add(turn) % PORTS;
        let port = FIRST_PORT + u16::try_from(offset).unwrap();
        if ["127.0.0.1", "0.0.0.0"]
            .iter()
            .all(|host| std::net::TcpListener::bind((*host, port)).is_ok())
        {
            return port;
        }
    }
}

const FIRST_PORT: u16 = 20000;
const PORTS: u32 = 12768;
