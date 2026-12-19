use std::sync::{Arc, Mutex};

use outlast::BoxError;
use outlast::events::{self, Expected, NewEvent, Recorded, Stream};
use outlast::projection;
use outlast::relay::{Relay, Runner, RunnerConfig, Undelivered};
use outlast_testkit::Postgres;
use serde_json::json;
use sqlx::PgPool;

struct Broker {
    sent: Arc<Mutex<Vec<String>>>,
}

impl Relay for Broker {
    async fn deliver(&self, events: &[Recorded]) -> Result<(), Undelivered> {
        let mut sent = self.sent.lock().unwrap();
        for event in events {
            sent.push(format!(
                "{} {} {}",
                event.stream.id, event.event_type, event.payload
            ));
        }
        Ok(())
    }
}

async fn quickstart(pool: &PgPool) -> Result<Vec<String>, BoxError> {
    let mut conn = pool.acquire().await?;
    let charged = NewEvent::new("charged", &json!({ "amount": 300 }))?;
    events::append(
        &mut conn,
        &Stream::new("wallet", "w1"),
        Expected::Any,
        &[charged],
    )
    .await?;
    let sent = Arc::new(Mutex::new(Vec::new()));
    let broker = Broker { sent: sent.clone() };
    let runner = Runner::new(pool.clone(), "broker", broker, RunnerConfig::default());
    while runner.run_once().await?.is_some() {}
    Ok(sent.lock().unwrap().clone())
}

async fn database() -> Postgres {
    Postgres::start(&[events::MIGRATIONS, projection::MIGRATIONS].concat()).await
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = database().await;
    for line in quickstart(&db.pool().await).await? {
        println!("relayed: {line}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_event_is_relayed_after_it_commits() {
        let db = database().await;
        let sent = quickstart(&db.pool().await).await.unwrap();
        assert_eq!(sent, vec![r#"w1 charged {"amount":300}"#]);
    }
}
