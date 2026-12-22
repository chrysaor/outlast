use outlast::BoxError;
use outlast::inbox::{self, Receipt};
use outlast_testkit::Postgres;
use sqlx::PgPool;
use uuid::Uuid;

const WALLET: &str = "CREATE TABLE wallet (id text PRIMARY KEY, balance bigint NOT NULL); \
     INSERT INTO wallet VALUES ('w1', 0)";

async fn on_charged(pool: &PgPool, message_id: Uuid, amount: i64) -> Result<Receipt, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let receipt = inbox::receive(&mut *tx, "wallet", message_id).await?;
    if receipt == Receipt::First {
        sqlx::query("UPDATE wallet SET balance = balance + $1 WHERE id = 'w1'")
            .bind(amount)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(receipt)
}

async fn quickstart(pool: &PgPool) -> Result<(Vec<Receipt>, i64), BoxError> {
    let message_id = Uuid::new_v4();
    let first = on_charged(pool, message_id, 300).await?;
    let repeat = on_charged(pool, message_id, 300).await?;
    let balance = sqlx::query_scalar("SELECT balance FROM wallet WHERE id = 'w1'")
        .fetch_one(pool)
        .await?;
    Ok((vec![first, repeat], balance))
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = Postgres::start(inbox::MIGRATIONS.iter().map(|m| m.sql).chain([WALLET])).await;
    let (receipts, balance) = quickstart(&db.pool().await).await?;
    println!("receipts: {receipts:?}, balance: {balance}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_message_received_twice_changes_the_balance_once() {
        let db = Postgres::start(inbox::MIGRATIONS.iter().map(|m| m.sql).chain([WALLET])).await;
        let (receipts, balance) = quickstart(&db.pool().await).await.unwrap();
        assert_eq!(receipts, vec![Receipt::First, Receipt::AlreadyProcessed]);
        assert_eq!(balance, 300);
    }
}
