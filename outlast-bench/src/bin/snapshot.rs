use std::time::Instant;

use outlast::BoxError;
use outlast::events::{self, Expected, NewEvent, Stream};
use outlast_testkit::Postgres;
use sqlx::PgConnection;

#[path = "../shared.rs"]
mod shared;
#[path = "../../../outlast/examples/snapshot/store.rs"]
mod store;

const SAMPLES: usize = 21;

async fn add(conn: &mut PgConnection, stream: &Stream, mut count: usize) -> Result<(), BoxError> {
    while count > 0 {
        let batch = (0..count.min(1000))
            .map(|_| NewEvent::new("pages-read", &2))
            .collect::<Result<Vec<_>, _>>()?;
        events::append(conn, stream, Expected::Any, &batch).await?;
        count -= batch.len();
    }
    Ok(())
}

fn report(operation: &str, mut samples: Vec<u64>) {
    samples.sort_unstable();
    println!(
        "{operation:>8} ms p50={:.3} p95={:.3} p99={:.3}",
        shared::percentile(&samples, 0.50),
        shared::percentile(&samples, 0.95),
        shared::percentile(&samples, 0.99)
    );
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = Postgres::start(
        events::MIGRATIONS
            .iter()
            .map(|m| m.sql)
            .chain([store::TABLE]),
    )
    .await;
    let pool = db.pool().await;
    let mut conn = pool.acquire().await?;
    for (size, tail) in [(100, 50), (10_000, 100), (100_000, 100)] {
        let stream = Stream::new("book", size.to_string());
        add(&mut conn, &stream, size - tail).await?;
        let prefix = store::full(&mut conn, &stream).await?;
        store::save(&mut conn, &prefix).await?;
        add(&mut conn, &stream, tail).await?;
        let expected = store::full(&mut conn, &stream).await?;
        assert_eq!(expected.pages, 2 * size as i64);
        assert_eq!(expected.version, size as u64);
        assert_eq!(store::restore(&mut conn, &stream).await?, expected);

        let mut replay = Vec::new();
        let mut restore = Vec::new();
        let mut save = Vec::new();
        for round in 0..SAMPLES {
            for from_snapshot in [round % 2 == 0, round % 2 != 0] {
                let start = Instant::now();
                let state = if from_snapshot {
                    store::restore(&mut conn, &stream).await?
                } else {
                    store::full(&mut conn, &stream).await?
                };
                let elapsed = u64::try_from(start.elapsed().as_micros())?;
                assert_eq!(state, expected);
                if from_snapshot {
                    restore.push(elapsed);
                } else {
                    replay.push(elapsed);
                }
            }
            let start = Instant::now();
            store::save(&mut conn, &prefix).await?;
            save.push(u64::try_from(start.elapsed().as_micros())?);
        }
        println!("events={size} tail={tail} samples={SAMPLES}");
        report("replay", replay);
        report("restore", restore);
        report("save", save);
    }
    Ok(())
}
