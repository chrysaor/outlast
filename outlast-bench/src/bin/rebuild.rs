use std::time::{Duration, Instant};

use outlast::BoxError;
use outlast::events::{self, Expected, NewEvent, Recorded, Stream};
use outlast::projection::{self, Outcome, Part, Projection, Runner, RunnerConfig};
use outlast_testkit::Postgres;
use sqlx::{PgConnection, PgPool};

const POLL: Duration = Duration::from_millis(20);
const BOOKS: u32 = 64;
const TABLE: &str = "CREATE TABLE totals (
    model text, book text, version bigint NOT NULL, pages bigint NOT NULL,
    PRIMARY KEY (model, book))";

struct Totals(String);

impl Projection for Totals {
    async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
        let changed = sqlx::query(
            "INSERT INTO totals AS t VALUES ($1, $2, $3, $4)
             ON CONFLICT (model, book) DO UPDATE SET
             version = excluded.version, pages = t.pages + excluded.pages
             WHERE t.version + 1 = excluded.version",
        )
        .bind(&self.0)
        .bind(&event.stream.id)
        .bind(i64::try_from(event.version)?)
        .bind(event.payload::<i64>()?)
        .execute(conn)
        .await?;
        if changed.rows_affected() != 1 {
            return Err("out of order".into());
        }
        Ok(())
    }
}

async fn add(pool: &PgPool, from: u32, count: u32) -> Result<(), BoxError> {
    let mut tx = pool.begin().await?;
    for book in 0..BOOKS {
        let batch = (1..=count)
            .map(|n| NewEvent::new("read", &(from + n)))
            .collect::<Result<Vec<_>, _>>()?;
        events::append(
            &mut tx,
            &Stream::new("book", book.to_string()),
            Expected::Any,
            &batch,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

fn runner(pool: &PgPool, model: &str, part: Part) -> Runner<Totals> {
    let mut config = RunnerConfig::default();
    config.batch = BOOKS;
    config.together = true;
    config.lease = Duration::from_secs(1);
    config.poll_interval = POLL;
    Runner::of_part(pool.clone(), model, part, Totals(model.into()), config)
}

async fn drain(pool: &PgPool, model: &str, part: Part) -> Result<(), BoxError> {
    let worker = runner(pool, model, part);
    let name = part.name_of(model);
    let mut poll = tokio::time::interval(POLL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        match worker.run_once().await? {
            Some(Outcome::Applied { .. }) => continue,
            None => {
                let status = projection::status(pool, &name)
                    .await?
                    .ok_or("missing cursor")?;
                if status.caught_up() && status.failed_event.is_none() {
                    return Ok(worker.release().await?);
                }
                poll.tick().await;
            }
            Some(_) => return Err("runner stopped or fenced".into()),
        }
    }
}

async fn follow(pool: &PgPool, model: &str, parts: u32) -> Result<(), BoxError> {
    let mut tasks = tokio::task::JoinSet::new();
    for part in Part::every(parts) {
        let pool = pool.clone();
        let model = model.to_owned();
        tasks.spawn(async move {
            tokio::time::timeout(Duration::from_secs(60), drain(&pool, &model, part)).await?
        });
    }
    while let Some(done) = tasks.join_next().await {
        done??;
    }
    Ok(())
}

async fn verify(pool: &PgPool, model: &str, parts: u32, version: u32) -> Result<(), BoxError> {
    let mut applied = 0;
    for part in Part::every(parts) {
        let status = projection::status(pool, &part.name_of(model))
            .await?
            .ok_or("missing cursor")?;
        assert!(status.caught_up() && status.failed_event.is_none());
        assert_eq!(status.failures, 0);
        applied += status.applied;
    }
    assert_eq!(applied, u64::from(BOOKS * version));
    let rows: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT book, version, pages FROM totals WHERE model = $1 ORDER BY book::integer",
    )
    .bind(model)
    .fetch_all(pool)
    .await?;
    assert_eq!(rows.len(), BOOKS as usize);
    for (book, (id, actual, pages)) in rows.into_iter().enumerate() {
        assert_eq!(id, book.to_string());
        assert_eq!(actual, i64::from(version));
        assert_eq!(pages, actual * (actual + 1) / 2);
    }
    Ok(())
}

async fn database() -> Postgres {
    Postgres::start(outlast::migrations().iter().map(|m| m.sql).chain([TABLE])).await
}

async fn compare(order: [u32; 3], release: bool, history: u32) -> Result<(), BoxError> {
    let db = database().await;
    let pool = db.pool().await;
    add(&pool, 0, history).await?;
    let mut models = Vec::new();
    for parts in order {
        let model = format!("books-{parts}");
        let start = Instant::now();
        follow(&pool, &model, parts).await?;
        let replay = start.elapsed();
        verify(&pool, &model, parts, history).await?;
        models.push((model, parts, replay));
    }

    add(&pool, history, 2).await?;
    for (model, parts, replay) in models {
        let part = Part::every(parts)[0];
        let first = runner(&pool, &model, part);
        assert!(matches!(
            first.run_once().await?,
            Some(Outcome::Applied { .. })
        ));
        let lag = projection::status(&pool, &part.name_of(&model))
            .await?
            .ok_or("missing cursor")?
            .lag_events;
        assert_eq!(lag, u64::from(BOOKS));
        let start = Instant::now();
        if release {
            first.release().await?;
        }
        drop(first);
        follow(&pool, &model, parts).await?;
        let recovery = start.elapsed();
        verify(&pool, &model, parts, history + 2).await?;
        let stop = if release { "release" } else { "drop" };
        println!(
            "{parts} parts, {stop}: replay={:.2} ms, stopped part lag={lag} events, recovery={:.2} ms",
            replay.as_secs_f64() * 1000.0,
            recovery.as_secs_f64() * 1000.0
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let history = 16;
    println!(
        "{BOOKS} streams, {} events before rebuild, {} more before handoff",
        BOOKS * history,
        BOOKS * 2
    );
    for release in [true, false] {
        for order in [[1, 2, 4], [4, 2, 1]] {
            compare(order, release, history).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn each_layout_replays_into_its_own_rows_and_applies_the_tail_once()
    -> Result<(), BoxError> {
        compare([1, 2, 4], true, 2).await
    }

    #[tokio::test]
    async fn an_empty_poll_after_a_stop_does_not_mean_caught_up() -> Result<(), BoxError> {
        let db = database().await;
        let pool = db.pool().await;
        add(&pool, 0, 2).await?;
        let part = Part::every(2)[0];
        let first = runner(&pool, "new", part);
        assert!(matches!(
            first.run_once().await?,
            Some(Outcome::Applied { .. })
        ));
        drop(first);
        tokio::time::timeout(Duration::from_secs(20), drain(&pool, "new", part)).await??;
        let status = projection::status(&pool, &part.name_of("new"))
            .await?
            .unwrap();
        assert_eq!(status.lag_events, 0);
        assert_eq!(
            status.applied,
            u64::try_from(
                (0..BOOKS)
                    .filter(|i| part.holds(&Stream::new("book", i.to_string())))
                    .count()
            )? * 2
        );
        Ok(())
    }
}
