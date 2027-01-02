use outlast::BoxError;
use outlast::deadline::{self, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig};
use outlast::events::{self, Expected, NewEvent, Recorded, Stream};
use outlast::outbox::{self, Backoff, Dispatcher, DispatcherConfig, Message, Transport};
use outlast::projection::{self, Projection, Runner, RunnerConfig};
use outlast_testkit::Postgres;
use sqlx::{PgConnection, PgPool};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
enum Service {
    Down,
    Ready,
}

impl Service {
    fn check(self) -> Result<(), BoxError> {
        match self {
            Self::Down => Err("service unavailable".into()),
            Self::Ready => Ok(()),
        }
    }
}

impl Transport for Service {
    fn kinds(&self) -> Vec<String> {
        vec!["placed".into()]
    }
    async fn send(&self, _: &Message) -> Result<(), BoxError> {
        self.check()
    }
}

impl DeadlineHandler for Service {
    fn kinds(&self) -> Vec<String> {
        vec!["expire".into()]
    }
    async fn handle(&self, _: &mut PgConnection, _: &Deadline) -> Result<(), BoxError> {
        self.check()
    }
}

impl Projection for Service {
    async fn apply(&self, _: &mut PgConnection, _: &Recorded) -> Result<(), BoxError> {
        self.check()
    }
}

async fn stall(pool: &PgPool) -> Result<(), BoxError> {
    let mut tx = pool.begin().await?;
    for sequence in [1, 2] {
        outbox::publish(&mut *tx, "order", "placed", &sequence).await?;
    }
    let id = deadline::schedule(&mut *tx, "expire", &1, Duration::ZERO).await?;
    events::append(
        &mut tx,
        &Stream::new("order", "1"),
        Expected::Any,
        &[NewEvent::new("placed", &1)?],
    )
    .await?;
    tx.commit().await?;
    let mut config = DispatcherConfig::default();
    config.backoff = Backoff::new(Duration::ZERO, Duration::ZERO);
    let dispatcher = Dispatcher::new(pool.clone(), Service::Down, config);
    assert!(matches!(
        dispatcher.run_once().await?,
        Some(outbox::Outcome::Retrying { .. })
    ));
    let mut config = WorkerConfig::default();
    config.max_attempts = 1;
    let worker = DeadlineWorker::new(pool.clone(), Service::Down, config);
    assert_eq!(
        worker.run_once().await?,
        Some(deadline::Outcome::Failed(id))
    );
    let runner = Runner::new(
        pool.clone(),
        "orders",
        Service::Down,
        RunnerConfig::default(),
    );
    assert!(matches!(
        runner.run_once().await?,
        Some(projection::Outcome::Stopped { .. })
    ));
    runner.release().await?;
    Ok(())
}

async fn recover(pool: &PgPool) -> Result<[Duration; 3], BoxError> {
    let start = Instant::now();
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let waiting = outbox::waiting(&mut *tx).await?;
    let messages = outbox::late(&mut *tx, Duration::ZERO, 2).await?;
    let overdue = deadline::overdue(&mut *tx).await?;
    let failed = deadline::failed(&mut *tx, 1).await?;
    let stopped = projection::status(&mut *tx, "orders")
        .await?
        .ok_or("runner missing")?;
    tx.commit().await?;

    let [first, second] = messages.as_slice() else {
        return Err("expected two messages".into());
    };
    let [target] = failed.as_slice() else {
        return Err("expected a failed deadline".into());
    };
    if waiting.messages != 2
        || first.key != second.key
        || first.last_error.is_none()
        || second.attempts != 0
        || overdue.failed != 1
        || target.kind != "expire"
        || stopped.failed_event.is_none()
        || stopped.held
        || stopped.lag_events != 1
    {
        return Err("unexpected incident state".into());
    }
    let diagnosed = Instant::now();

    let mut tx = pool.begin().await?;
    if !deadline::run_again(&mut *tx, target.id).await? {
        return Err("deadline no longer failed".into());
    }
    tx.commit().await?;
    let worker = DeadlineWorker::new(pool.clone(), Service::Ready, WorkerConfig::default());
    assert_eq!(
        worker.run_once().await?,
        Some(deadline::Outcome::Completed(target.id))
    );
    let dispatcher = Dispatcher::new(pool.clone(), Service::Ready, DispatcherConfig::default());
    for message in [first, second] {
        assert_eq!(
            dispatcher.run_once().await?,
            Some(outbox::Outcome::Delivered(message.id))
        );
    }
    let runner = Runner::new(
        pool.clone(),
        "orders",
        Service::Ready,
        RunnerConfig::default(),
    );
    assert!(matches!(
        runner.run_once().await?,
        Some(projection::Outcome::Applied { events: 1, .. })
    ));
    runner.release().await?;
    let resumed = Instant::now();

    assert_eq!(outbox::waiting(pool).await?.messages, 0);
    let overdue = deadline::overdue(pool).await?;
    assert_eq!(overdue.failed, 0);
    assert!(overdue.oldest.is_none());
    let status = projection::status(pool, "orders")
        .await?
        .ok_or("runner missing")?;
    assert!(status.caught_up() && status.failed_event.is_none());
    assert_eq!(status.applied, stopped.applied + 1);
    Ok([diagnosed - start, resumed - diagnosed, resumed.elapsed()])
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = Postgres::start(outlast::migrations().iter().map(|m| m.sql)).await;
    let pool = db.pool().await;
    let mut samples = Vec::new();
    for _ in 0..100 {
        stall(&pool).await?;
        let [read, resume, verify] = recover(&pool).await?;
        samples.push([read, resume, verify, read + resume + verify]);
    }
    println!("100 recoveries: two ordered sends, one failed deadline, one stopped projection each");
    for (i, stage) in ["diagnose", "resume", "verify", "total"].iter().enumerate() {
        samples.sort_unstable_by_key(|sample| sample[i]);
        println!(
            "{stage} (us): p50={} p95={} p99={}",
            samples[49][i].as_micros(),
            samples[94][i].as_micros(),
            samples[98][i].as_micros()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_second_failed_deadline_requires_a_fresh_decision() -> Result<(), BoxError> {
        let db = Postgres::start(outlast::migrations().iter().map(|m| m.sql)).await;
        let pool = db.pool().await;
        stall(&pool).await?;
        let id = deadline::schedule(&pool, "expire", &2, Duration::ZERO).await?;
        let mut config = WorkerConfig::default();
        config.max_attempts = 1;
        let worker = DeadlineWorker::new(pool.clone(), Service::Down, config);
        assert_eq!(
            worker.run_once().await?,
            Some(deadline::Outcome::Failed(id))
        );
        assert!(recover(&pool).await.is_err());
        assert_eq!(deadline::overdue(&pool).await?.failed, 2);
        assert_eq!(outbox::waiting(&pool).await?.messages, 2);
        assert!(
            projection::status(&pool, "orders")
                .await?
                .unwrap()
                .failed_event
                .is_some()
        );
        Ok(())
    }

    #[tokio::test]
    async fn recovery_resumes_the_same_cursor_twice() -> Result<(), BoxError> {
        let db = Postgres::start(outlast::migrations().iter().map(|m| m.sql)).await;
        let pool = db.pool().await;
        for round in 1..=2 {
            stall(&pool).await?;
            recover(&pool).await?;
            let status = projection::status(&pool, "orders").await?.unwrap();
            assert_eq!(status.applied, round);
            assert_eq!(status.failures, round);
            assert!(status.failed_event.is_none() && status.caught_up());
        }
        Ok(())
    }
}
