use outlast::deadline::{BoxError, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig};
use outlast::outbox::{Dispatcher, DispatcherConfig, Message, Transport};
use sqlx::{PgConnection, PgPool};

struct Faulty;

impl DeadlineHandler for Faulty {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, _: &Deadline) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO effect (note) VALUES ('faulty')")
            .execute(conn)
            .await?;
        panic!("the handler panicked")
    }
}

impl Transport for Faulty {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, _: &Message) -> Result<(), BoxError> {
        panic!("the transport panicked")
    }
}

#[tokio::main]
async fn main() {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL is set");
    let pool = PgPool::connect(&url).await.expect("the pool connects");
    let patience = tokio::time::sleep(std::time::Duration::from_secs(20));
    match std::env::args().nth(1).as_deref() {
        Some("deadline") => {
            DeadlineWorker::new(pool, Faulty, WorkerConfig::default())
                .run(patience)
                .await;
        }
        Some("outbox") => {
            Dispatcher::new(pool, Faulty, DispatcherConfig::default())
                .run(patience)
                .await;
        }
        other => panic!("unknown worker: {other:?}"),
    }
}
