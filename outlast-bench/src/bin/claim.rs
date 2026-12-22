use std::time::{Duration, Instant};

use sqlx::pool::PoolConnection;
use sqlx::{AssertSqlSafe, Connection, PgPool, Postgres as Pg};

#[path = "../shared.rs"]
mod shared;

use shared::{median, start};

const SIZES: &[i64] = &[10_000, 100_000, 1_000_000];
const RUNS: usize = 21;
const CLAIM: &str = include_str!("../../../outlast/src/sql/outbox_claim.sql");
const ARGS: &str = "(gen_random_uuid(), 30, ARRAY['many'], 10)";

struct Case {
    mode: &'static str,
    name: &'static str,
    sql: String,
    planned_while_waiting: bool,
}

async fn plan(pool: &PgPool, case: &Case) -> PoolConnection<Pg> {
    let mut conn = pool.acquire().await.unwrap();
    let (mode, sql) = (case.mode, &case.sql);
    sqlx::raw_sql(AssertSqlSafe(format!(
        "DEALLOCATE ALL; SET plan_cache_mode = {mode}; PREPARE claim AS {sql}"
    )))
    .execute(&mut *conn)
    .await
    .unwrap();
    for _ in 0..6 {
        claim(&mut conn).await;
    }
    conn
}

async fn claim(conn: &mut PoolConnection<Pg>) -> Duration {
    let mut tx = conn.begin().await.unwrap();
    let started = Instant::now();
    sqlx::raw_sql(AssertSqlSafe(format!("EXECUTE claim{ARGS}")))
        .execute(&mut *tx)
        .await
        .unwrap();
    let took = started.elapsed();
    tx.rollback().await.unwrap();
    took
}

async fn scan(conn: &mut PoolConnection<Pg>) -> String {
    let plan: Vec<String> =
        sqlx::query_scalar(AssertSqlSafe(format!("EXPLAIN EXECUTE claim{ARGS}")))
            .fetch_all(&mut **conn)
            .await
            .unwrap();
    plan.iter()
        .find(|line| line.contains(" Scan") && line.contains(" h "))
        .map(|line| {
            line.trim()
                .trim_start_matches("->")
                .trim()
                .split("  ")
                .next()
                .unwrap()
                .to_owned()
        })
        .unwrap_or_default()
}

#[tokio::main]
async fn main() {
    let db = start(outlast::outbox::MIGRATIONS.iter().map(|m| m.sql), false).await;
    let pool = db.pool().await;
    let cases = [
        ("now()", CLAIM.replace("(SELECT now())", "now()")),
        ("(SELECT now())", CLAIM.to_owned()),
    ]
    .into_iter()
    .flat_map(|(name, sql)| {
        ["auto", "force_generic_plan"]
            .into_iter()
            .flat_map(move |mode| {
                let sql = sql.clone();
                [true, false].map(move |planned_while_waiting| Case {
                    mode,
                    name,
                    sql: sql.clone(),
                    planned_while_waiting,
                })
            })
    })
    .collect::<Vec<_>>();
    println!("claim of 10 messages, generic plan of a connection, median of {RUNS} runs");
    println!(
        "{:>9}  {:<18} {:<15} {:<22} {:>9}  plan",
        "messages", "plan_cache_mode", "compares with", "planned while", "ms"
    );
    for &size in SIZES {
        sqlx::query("TRUNCATE outlast_outbox")
            .execute(&pool)
            .await
            .unwrap();
        let wait = 10.0 + size as f64 / 40_000.0;
        sqlx::query(
            "INSERT INTO outlast_outbox (message_id, key, kind, payload, available_at) \
             SELECT gen_random_uuid(), 'key-' || n, 'many', '{}', now() + make_interval(secs => $2) \
             FROM generate_series(1, $1) n",
        )
        .bind(size)
        .bind(wait)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql("VACUUM ANALYZE outlast_outbox")
            .execute(&pool)
            .await
            .unwrap();
        let mut conns = Vec::new();
        for case in cases.iter().filter(|c| c.planned_while_waiting) {
            conns.push((case, plan(&pool, case).await));
        }
        let left: f64 = sqlx::query_scalar(
            "SELECT extract(epoch FROM min(available_at) - clock_timestamp())::float8 FROM outlast_outbox",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            left > 0.0,
            "the messages became available before the plans were made"
        );
        tokio::time::sleep(Duration::from_secs_f64(left + 1.0)).await;
        for case in cases.iter().filter(|c| !c.planned_while_waiting) {
            conns.push((case, plan(&pool, case).await));
        }
        for (case, conn) in &mut conns {
            let mut times = Vec::new();
            for _ in 0..RUNS {
                times.push(claim(conn).await.as_secs_f64() * 1000.0);
            }
            let (mid, _, _) = median(times);
            let when = if case.planned_while_waiting {
                "every message waited"
            } else {
                "messages available"
            };
            println!(
                "{size:>9}  {:<18} {:<15} {:<22} {mid:>9.3}  {}",
                case.mode,
                case.name,
                when,
                scan(conn).await
            );
        }
    }
}
