use std::time::Duration;

use outlast::deadline::{DeadlineWorker, WorkerConfig};
use outlast::inbox::{self, Receipt};
use outlast::outbox::{self, Backoff, Dispatcher, DispatcherConfig, Message, Transport};
use outlast::saga::{BoxError, Delivery, Saga, Step, Timeouts, deliver};
use outlast_testkit::Postgres;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool, PgTransaction, types::Json};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Request {
    request: String,
    revision: u32,
    amount: i64,
    expires_us: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Command {
    operation: String,
    terms: Request,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
enum State {
    Waiting(Request),
    Expired(Request),
    Pending(Command),
    Paid(Command),
}

enum Action {
    Prepare { amount: i64, seconds: u32 },
    Revise(i64),
    Approved(u32),
    Paid(Command),
}

struct Event {
    request: String,
    id: Uuid,
    now_us: i64,
    action: Action,
}

struct Refund;

impl Saga for Refund {
    const KIND: &'static str = "refund";
    type State = State;
    type Message = Event;
    type Effect = ();

    fn id(&self, event: &Event) -> String {
        event.request.clone()
    }

    fn start(&self, event: &Event) -> Option<Step<State, ()>> {
        let Action::Prepare { amount, seconds } = event.action else {
            return None;
        };
        let terms = Request {
            request: event.request.clone(),
            revision: 1,
            amount,
            expires_us: event.now_us + i64::from(seconds) * 1_000_000,
        };
        Some(Step::to(State::Waiting(terms)).deadline(Duration::from_secs(seconds.into())))
    }

    fn handle(&self, state: State, event: &Event) -> Step<State, ()> {
        match (state, &event.action) {
            (State::Waiting(terms), _) if event.now_us >= terms.expires_us => {
                Step::end(State::Expired(terms))
            }
            (State::Waiting(mut terms), Action::Revise(amount)) => {
                terms.amount = *amount;
                terms.revision = terms.revision.checked_add(1).expect("revision exhausted");
                Step::to(State::Waiting(terms))
            }
            (State::Waiting(terms), Action::Approved(revision)) if *revision == terms.revision => {
                let command = Command {
                    operation: event.id.to_string(),
                    terms,
                };
                Step::to(State::Pending(command.clone()))
                    .clear_deadline()
                    .send("refund", &command)
            }
            (State::Pending(command), Action::Paid(result)) if command == *result => {
                Step::end(State::Paid(command))
            }
            (state, _) => Step::to(state),
        }
    }

    fn timeout(&self, state: State) -> Step<State, ()> {
        match state {
            State::Waiting(terms) => Step::end(State::Expired(terms)),
            state => Step::to(state),
        }
    }

    async fn perform(&self, _: &mut PgConnection, _: ()) -> Result<(), BoxError> {
        Ok(())
    }
}

async fn record(
    tx: &mut PgTransaction<'_>,
    request: &str,
    id: Uuid,
    action: Action,
) -> Result<Delivery, BoxError> {
    let now_us = sqlx::query_scalar("SELECT (extract(epoch FROM now()) * 1000000)::bigint")
        .fetch_one(&mut **tx)
        .await?;
    let event = Event {
        request: request.to_owned(),
        id,
        now_us,
        action,
    };
    Ok(deliver(tx, &Refund, id, &event).await?)
}

async fn submit(
    pool: &PgPool,
    request: &str,
    id: Uuid,
    action: Action,
) -> Result<Delivery, BoxError> {
    let mut tx = pool.begin().await?;
    let delivery = record(&mut tx, request, id, action).await?;
    tx.commit().await?;
    Ok(delivery)
}

async fn prepare(pool: &PgPool, request: &str, amount: i64, seconds: u32) -> Result<(), BoxError> {
    let _ = submit(
        pool,
        request,
        Uuid::new_v4(),
        Action::Prepare { amount, seconds },
    )
    .await?;
    Ok(())
}

enum Actor {
    Human,
    Assistant,
}

async fn approve(
    pool: &PgPool,
    request: &str,
    actor: Actor,
    revision: u32,
) -> Result<Option<Delivery>, BoxError> {
    match actor {
        Actor::Assistant => Ok(None),
        Actor::Human => Ok(Some(
            submit(pool, request, Uuid::new_v4(), Action::Approved(revision)).await?,
        )),
    }
}

async fn state(pool: &PgPool, request: &str) -> Result<State, BoxError> {
    let Json(state) =
        sqlx::query_scalar("SELECT state FROM outlast_saga WHERE kind = $1 AND id = $2")
            .bind(Refund::KIND)
            .bind(request)
            .fetch_one(pool)
            .await?;
    Ok(state)
}

struct Receiver {
    pool: PgPool,
    lose_reply: bool,
}

impl Receiver {
    async fn apply(&self, command: &Command) -> Result<Command, BoxError> {
        let mut tx = self.pool.begin().await?;
        let operation = Uuid::parse_str(&command.operation)?;
        let receipt = inbox::receive(&mut *tx, "refund-provider", operation).await?;
        if receipt == Receipt::First {
            sqlx::query(
                "INSERT INTO refunds (operation, result) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            )
            .bind(operation)
            .bind(Json(command))
            .execute(&mut *tx)
            .await?;
        }
        let Json(result): Json<Command> =
            sqlx::query_scalar("SELECT result FROM refunds WHERE operation = $1")
                .bind(operation)
                .fetch_one(&mut *tx)
                .await?;
        if result != *command {
            return Err("operation reused with different terms".into());
        }
        tx.commit().await?;
        Ok(result)
    }
}

impl Transport for Receiver {
    fn kinds(&self) -> Vec<String> {
        vec!["refund".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let result = self.apply(&message.payload()?).await?;
        if self.lose_reply {
            return Err("reply lost after receiver commit".into());
        }
        let _ = submit(&self.pool, &message.key, message.id, Action::Paid(result)).await?;
        Ok(())
    }
}

fn dispatcher(pool: &PgPool, lose_reply: bool) -> Dispatcher<Receiver> {
    let receiver = Receiver {
        pool: pool.clone(),
        lose_reply,
    };
    let mut config = DispatcherConfig::default();
    config.backoff = Backoff::new(Duration::ZERO, Duration::ZERO);
    Dispatcher::new(pool.clone(), receiver, config)
}

async fn database() -> Postgres {
    let migrations = outlast::migrations();
    Postgres::start(
        migrations
            .iter()
            .map(|m| m.sql)
            .chain(["CREATE TABLE refunds (operation uuid PRIMARY KEY, result jsonb NOT NULL)"]),
    )
    .await
}

async fn recover(db: &Postgres) -> Result<Command, BoxError> {
    let first = db.pool().await;
    prepare(&first, "r", 100, 3600).await?;
    let _ = submit(&first, "r", Uuid::new_v4(), Action::Revise(200)).await?;
    first.close().await;

    let second = db.pool().await;
    assert_eq!(approve(&second, "r", Actor::Assistant, 2).await?, None);
    approve(&second, "r", Actor::Human, 1).await?;
    println!(
        "After suggestion and stale approval: {:?}",
        state(&second, "r").await?
    );
    approve(&second, "r", Actor::Human, 2).await?;
    second.close().await;

    let sender = db.pool().await;
    let Some(outbox::Outcome::Retrying { id, .. }) = dispatcher(&sender, true).run_once().await?
    else {
        return Err("expected a lost reply".into());
    };
    let State::Pending(command) = state(&sender, "r").await? else {
        return Err("expected an unknown result".into());
    };
    let Json(applied): Json<Command> =
        sqlx::query_scalar("SELECT result FROM refunds WHERE operation = $1")
            .bind(Uuid::parse_str(&command.operation)?)
            .fetch_one(&sender)
            .await?;
    assert_eq!(applied, command);
    println!("Unknown result for {}", command.operation);
    sender.close().await;

    let retry = db.pool().await;
    assert_eq!(
        dispatcher(&retry, false).run_once().await?,
        Some(outbox::Outcome::Delivered(id))
    );
    assert_eq!(state(&retry, "r").await?, State::Paid(command.clone()));
    println!(
        "Confirmed refund of {} for {}",
        command.terms.amount, command.operation
    );
    Ok(command)
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = database().await;
    recover(&db).await?;
    let pool = db.pool().await;
    prepare(&pool, "late", 300, 0).await?;
    let worker = DeadlineWorker::new(pool.clone(), Timeouts::new(Refund), WorkerConfig::default());
    let _ = worker.run_once().await?;
    println!("Without approval: {:?}", state(&pool, "late").await?);
    Ok(())
}

#[cfg(test)]
#[path = "refund/tests.rs"]
mod tests;
