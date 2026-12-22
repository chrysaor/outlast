use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use sqlx::PgPool;

struct Stdout;

impl Transport for Stdout {
    fn kinds(&self) -> Vec<String> {
        vec!["wallet-charged".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        println!(
            "{} {} {} {}",
            message.id, message.key, message.kind, message.payload
        );
        Ok(())
    }
}

async fn charge(pool: &PgPool, wallet: &str, amount: i64) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("UPDATE wallet SET balance = balance + $2 WHERE id = $1")
        .bind(wallet)
        .bind(amount)
        .execute(&mut *tx)
        .await?;
    outbox::publish(&mut *tx, wallet, "wallet-charged", &amount).await?;
    tx.commit().await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    for migration in outlast::migrations() {
        sqlx::raw_sql(migration.sql).execute(&pool).await?;
    }
    sqlx::raw_sql(
        "CREATE TABLE wallet (id text PRIMARY KEY, balance bigint NOT NULL);
         INSERT INTO wallet VALUES ('w1', 0)",
    )
    .execute(&pool)
    .await?;

    charge(&pool, "w1", 300).await?;

    let dispatcher = Dispatcher::new(pool, Stdout, DispatcherConfig::default());
    dispatcher
        .run(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await;
    Ok(())
}
