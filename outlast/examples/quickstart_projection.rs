use outlast::BoxError;
use outlast::events::{self, Expected, NewEvent, Recorded, Stream};
use outlast::projection::{self, Projection, Runner, RunnerConfig};
use outlast_testkit::Postgres;
use serde_json::json;
use sqlx::{PgConnection, PgPool};

const BALANCE: &str = "CREATE TABLE balance (wallet text PRIMARY KEY, amount bigint NOT NULL)";

struct Balances;

impl Projection for Balances {
    async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
        if event.event_type == "charged" {
            sqlx::query(
                "INSERT INTO balance VALUES ($1, $2) \
                 ON CONFLICT (wallet) DO UPDATE SET amount = balance.amount + $2",
            )
            .bind(&event.stream.id)
            .bind(event.payload["amount"].as_i64().unwrap_or(0))
            .execute(conn)
            .await?;
        }
        Ok(())
    }
}

async fn quickstart(pool: &PgPool) -> Result<i64, BoxError> {
    let mut conn = pool.acquire().await?;
    for amount in [300, 200] {
        let charged = NewEvent::new("charged", &json!({ "amount": amount }))?;
        events::append(
            &mut conn,
            &Stream::new("wallet", "w1"),
            Expected::Any,
            &[charged],
        )
        .await?;
    }
    let runner = Runner::new(pool.clone(), "balances", Balances, RunnerConfig::default());
    while runner.run_once().await?.is_some() {}
    Ok(
        sqlx::query_scalar("SELECT amount FROM balance WHERE wallet = 'w1'")
            .fetch_one(pool)
            .await?,
    )
}

async fn database() -> Postgres {
    Postgres::start(&[events::MIGRATIONS, projection::MIGRATIONS, &[BALANCE]].concat()).await
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = database().await;
    println!("balance of w1: {}", quickstart(&db.pool().await).await?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_projection_sums_the_charges() {
        let db = database().await;
        assert_eq!(quickstart(&db.pool().await).await.unwrap(), 500);
    }
}
