use outlast::BoxError;
use outlast::events::{self, AppendError, Appended, Expected, NewEvent, Stream};
use outlast_testkit::Postgres;
use serde_json::json;
use sqlx::PgPool;

async fn quickstart(pool: &PgPool) -> Result<(Vec<String>, AppendError), BoxError> {
    let wallet = Stream::new("wallet", "w1");
    let mut conn = pool.acquire().await?;
    let opened = NewEvent::new("opened", &json!({ "owner": "ada" }))?;
    let charged = NewEvent::new("charged", &json!({ "amount": 300 }))?;
    let appended =
        events::append(&mut conn, &wallet, Expected::NoStream, &[opened, charged]).await?;
    assert_eq!(appended, Appended::Written { version: 2 });

    let late = NewEvent::new("charged", &json!({ "amount": 50 }))?;
    let conflict = events::append(&mut conn, &wallet, Expected::Version(1), &[late])
        .await
        .unwrap_err();

    let history = events::read_stream(pool, &wallet, 0, 100)
        .await?
        .into_iter()
        .map(|event| format!("{} {} {}", event.version, event.event_type, event.payload))
        .collect();
    Ok((history, conflict))
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = Postgres::start(events::MIGRATIONS.iter().map(|m| m.sql)).await;
    let (history, conflict) = quickstart(&db.pool().await).await?;
    for line in history {
        println!("event: {line}");
    }
    println!("append at version 1: {conflict}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_stream_keeps_its_order_and_refuses_a_stale_append() {
        let db = Postgres::start(events::MIGRATIONS.iter().map(|m| m.sql)).await;
        let (history, conflict) = quickstart(&db.pool().await).await.unwrap();
        assert_eq!(
            history,
            vec![r#"1 opened {"owner":"ada"}"#, r#"2 charged {"amount":300}"#]
        );
        assert!(matches!(conflict, AppendError::Conflict { actual: 2, .. }));
    }
}
