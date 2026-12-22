use std::sync::{Arc, Mutex};

use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use outlast_testkit::Postgres;
use sqlx::PgPool;

const WALLET: &str = "CREATE TABLE wallet (id text PRIMARY KEY, balance bigint NOT NULL); \
     INSERT INTO wallet VALUES ('w1', 0)";

struct Broker {
    sent: Arc<Mutex<Vec<String>>>,
}

impl Transport for Broker {
    fn kinds(&self) -> Vec<String> {
        vec!["wallet-charged".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let line = format!("{} {} {}", message.key, message.kind, message.payload);
        self.sent.lock().unwrap().push(line);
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

async fn quickstart(pool: &PgPool) -> Result<Vec<String>, BoxError> {
    charge(pool, "w1", 300).await?;
    let sent = Arc::new(Mutex::new(Vec::new()));
    let broker = Broker { sent: sent.clone() };
    let dispatcher = Dispatcher::new(pool.clone(), broker, DispatcherConfig::default());
    while dispatcher.run_once().await?.is_some() {}
    Ok(sent.lock().unwrap().clone())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = Postgres::start(outbox::MIGRATIONS.iter().map(|m| m.sql).chain([WALLET])).await;
    for line in quickstart(&db.pool().await).await? {
        println!("sent: {line}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_charge_is_sent_once_it_commits() {
        let db = Postgres::start(outbox::MIGRATIONS.iter().map(|m| m.sql).chain([WALLET])).await;
        let sent = quickstart(&db.pool().await).await.unwrap();
        assert_eq!(sent, vec!["w1 wallet-charged 300"]);
    }
}
