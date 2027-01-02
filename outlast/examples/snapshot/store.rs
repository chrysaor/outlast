use outlast::BoxError;
use outlast::events::{self, Recorded, Stream};
use sqlx::PgConnection;
use uuid::Uuid;

pub(super) const TABLE: &str = "CREATE TABLE reading_snapshot (
    kind text NOT NULL, id text NOT NULL, format integer NOT NULL,
    version bigint NOT NULL CHECK (version > 0), event_id uuid NOT NULL,
    pages bigint NOT NULL, PRIMARY KEY (kind, id, format))";

#[derive(Debug, PartialEq)]
pub(super) struct Progress {
    stream: Stream,
    pub(super) pages: i64,
    pub(super) version: u64,
    event_id: Option<Uuid>,
}

impl Progress {
    fn apply(mut self, event: &Recorded) -> Result<Self, BoxError> {
        if event.event_type != "pages-read" {
            return Err("unknown reading event".into());
        }
        self.pages = self
            .pages
            .checked_add(event.payload::<i64>()?)
            .ok_or("page count overflow")?;
        self.version = event.version;
        self.event_id = Some(event.id);
        Ok(self)
    }
}

pub(super) async fn full(conn: &mut PgConnection, stream: &Stream) -> Result<Progress, BoxError> {
    let empty = Progress {
        stream: stream.clone(),
        pages: 0,
        version: 0,
        event_id: None,
    };
    let (state, _) =
        events::load(conn, stream, Ok(empty), |state, event| state?.apply(event)).await?;
    state
}

pub(super) async fn save(conn: &mut PgConnection, state: &Progress) -> Result<(), BoxError> {
    let Some(event_id) = state.event_id else {
        return Ok(());
    };
    sqlx::query(
        "INSERT INTO reading_snapshot (kind, id, format, version, event_id, pages) \
         VALUES ($1, $2, 1, $3, $4, $5) \
         ON CONFLICT (kind, id, format) DO UPDATE SET \
         version = excluded.version, event_id = excluded.event_id, pages = excluded.pages \
         WHERE reading_snapshot.version <= excluded.version",
    )
    .bind(&state.stream.kind)
    .bind(&state.stream.id)
    .bind(i64::try_from(state.version)?)
    .bind(event_id)
    .bind(state.pages)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn restore(
    conn: &mut PgConnection,
    stream: &Stream,
) -> Result<Progress, BoxError> {
    let saved: Option<(i64, Uuid, i64)> = sqlx::query_as(
        "SELECT version, event_id, pages FROM reading_snapshot WHERE kind = $1 AND id = $2 AND format = 1",
    )
    .bind(&stream.kind)
    .bind(&stream.id)
    .fetch_optional(&mut *conn).await?;
    let Some((version, id, pages)) = saved else {
        return full(conn, stream).await;
    };
    let version = u64::try_from(version)?;
    let mut page = events::read_stream(&mut *conn, stream, version - 1, 500).await?;
    if !matches!(page.first(), Some(event) if event.version == version && event.id == id) {
        return full(conn, stream).await;
    }
    let mut state = Progress {
        stream: stream.clone(),
        pages,
        version,
        event_id: Some(id),
    };
    state = page[1..].iter().try_fold(state, Progress::apply)?;
    while page.len() == 500 {
        page = events::read_stream(&mut *conn, stream, state.version, 500).await?;
        state = page.iter().try_fold(state, Progress::apply)?;
    }
    Ok(state)
}
