#[path = "snapshot/store.rs"]
mod store;

#[tokio::main]
async fn main() -> Result<(), outlast::BoxError> {
    use outlast::events::{self, Expected, NewEvent, Stream};
    use outlast_testkit::Postgres;

    let db = Postgres::start(
        events::MIGRATIONS
            .iter()
            .map(|m| m.sql)
            .chain([store::TABLE]),
    )
    .await;
    let pool = db.pool().await;
    let book = Stream::new("book", "a");
    let mut tx = pool.begin().await?;
    events::append(
        &mut tx,
        &book,
        Expected::NoStream,
        &[NewEvent::new("pages-read", &7)?],
    )
    .await?;
    let first = store::full(&mut tx, &book).await?;
    store::save(&mut tx, &first).await?;
    tx.commit().await?;

    let mut tx = pool.begin().await?;
    events::append(
        &mut tx,
        &book,
        Expected::Version(first.version),
        &[NewEvent::new("pages-read", &2)?],
    )
    .await?;
    let progress = store::restore(&mut tx, &book).await?;
    tx.commit().await?;
    println!("{} pages at version {}", progress.pages, progress.version);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::store::*;
    use outlast::BoxError;
    use outlast::events::{self, AppendError, Expected, NewEvent, Stream};
    use outlast_testkit::Postgres;

    #[tokio::test]
    async fn an_old_snapshot_replays_each_later_event_once_and_checks_the_version()
    -> Result<(), BoxError> {
        let db = Postgres::start(events::MIGRATIONS.iter().map(|m| m.sql).chain([TABLE])).await;
        let pool = db.pool().await;
        let mut reader = pool.acquire().await?;
        let book = Stream::new("book", "a");
        assert_eq!(restore(&mut reader, &book).await?.version, 0);
        let mut tx = pool.begin().await?;
        events::append(
            &mut tx,
            &book,
            Expected::NoStream,
            &[NewEvent::new("pages-read", &7)?],
        )
        .await?;
        let first = full(&mut tx, &book).await?;
        save(&mut tx, &first).await?;
        tx.commit().await?;
        assert_eq!(restore(&mut reader, &book).await?, first);

        let mut writer = pool.begin().await?;
        let tail = (0..1001)
            .map(|_| NewEvent::new("pages-read", &2))
            .collect::<Result<Vec<_>, _>>()?;
        events::append(&mut writer, &book, Expected::Version(1), &tail).await?;
        let stale = restore(&mut reader, &book).await?;
        assert_eq!(stale, first);
        let current = restore(&mut writer, &book).await?;
        assert_eq!((current.pages, current.version), (2009, 1002));
        writer.commit().await?;
        let late = NewEvent::new("pages-read", &1)?;
        assert!(matches!(
            events::append(
                &mut reader,
                &book,
                Expected::Version(stale.version),
                &[late]
            )
            .await,
            Err(AppendError::Conflict { actual: 1002, .. })
        ));
        assert_eq!(
            restore(&mut reader, &book).await?,
            full(&mut reader, &book).await?
        );
        save(&mut reader, &current).await?;
        save(&mut reader, &first).await?;
        let stored: i64 = sqlx::query_scalar("SELECT version FROM reading_snapshot")
            .fetch_one(&mut *reader)
            .await?;
        assert_eq!(stored, 1002);
        Ok(())
    }

    #[tokio::test]
    async fn a_rolled_back_or_incompatible_snapshot_cannot_replace_history() -> Result<(), BoxError>
    {
        let db = Postgres::start(events::MIGRATIONS.iter().map(|m| m.sql).chain([TABLE])).await;
        let pool = db.pool().await;
        let mut conn = pool.acquire().await?;
        let book = Stream::new("book", "a");
        let mut tx = pool.begin().await?;
        events::append(
            &mut tx,
            &book,
            Expected::NoStream,
            &[NewEvent::new("pages-read", &7)?],
        )
        .await?;
        let state = full(&mut tx, &book).await?;
        save(&mut tx, &state).await?;
        tx.rollback().await?;
        assert_eq!(restore(&mut conn, &book).await?.version, 0);
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM reading_snapshot")
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!(count, 0);

        events::append(
            &mut conn,
            &book,
            Expected::NoStream,
            &[NewEvent::new("pages-read", &9)?],
        )
        .await?;
        let actual = full(&mut conn, &book).await?;
        save(&mut conn, &state).await?;
        assert_eq!(restore(&mut conn, &book).await?, actual);
        save(&mut conn, &actual).await?;
        sqlx::query("UPDATE reading_snapshot SET format = 2, pages = 99")
            .execute(&mut *conn)
            .await?;
        assert_eq!(restore(&mut conn, &book).await?, actual);
        sqlx::query("UPDATE reading_snapshot SET format = 1, version = 10")
            .execute(&mut *conn)
            .await?;
        assert_eq!(restore(&mut conn, &book).await?, actual);
        Ok(())
    }
}
