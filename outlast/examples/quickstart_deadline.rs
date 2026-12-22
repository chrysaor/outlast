use std::time::Duration;

use outlast::BoxError;
use outlast::deadline::{self, Deadline, DeadlineHandler, DeadlineWorker, Outcome, WorkerConfig};
use outlast_testkit::Postgres;
use sqlx::{PgConnection, PgPool};

const HOLD: &str = "CREATE TABLE hold (id text PRIMARY KEY, status text NOT NULL); \
     INSERT INTO hold VALUES ('h1', 'held')";

struct Expire;

impl DeadlineHandler for Expire {
    fn kinds(&self) -> Vec<String> {
        vec!["hold-expires".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let hold: String = deadline.payload()?;
        sqlx::query("UPDATE hold SET status = 'expired' WHERE id = $1 AND status = 'held'")
            .bind(hold)
            .execute(conn)
            .await?;
        Ok(())
    }
}

async fn quickstart(pool: &PgPool) -> Result<String, BoxError> {
    let mut tx = pool.begin().await?;
    let id = deadline::schedule(&mut *tx, "hold-expires", "h1", Duration::ZERO).await?;
    tx.commit().await?;
    let worker = DeadlineWorker::new(pool.clone(), Expire, WorkerConfig::default());
    assert_eq!(worker.run_once().await?, Some(Outcome::Completed(id)));
    Ok(
        sqlx::query_scalar("SELECT status FROM hold WHERE id = 'h1'")
            .fetch_one(pool)
            .await?,
    )
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = Postgres::start(deadline::MIGRATIONS.iter().map(|m| m.sql).chain([HOLD])).await;
    println!("hold h1: {}", quickstart(&db.pool().await).await?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_due_deadline_expires_the_hold() {
        let db = Postgres::start(deadline::MIGRATIONS.iter().map(|m| m.sql).chain([HOLD])).await;
        assert_eq!(quickstart(&db.pool().await).await.unwrap(), "expired");
    }
}
