//! A transactional outbox in SQLite.
#![doc = include_str!("../../docs/sqlite-outbox.md")]

use std::future::Future;
use std::pin::pin;

use serde::Serialize;
use sqlx::{Row, SqliteExecutor, SqlitePool};
use uuid::Uuid;

pub use crate::outbox::{DispatcherConfig, Message, Outcome, Transport, Wake};
use crate::worker::Panics;

/// The SQL that creates the table of the SQLite outbox, in order.
pub const MIGRATIONS: &[&str] = &[include_str!(
    "../../migrations/sqlite/outbox/0001_create_outlast_outbox.sql"
)];

const DELETE: &str = "DELETE FROM outlast_outbox WHERE id = ?1 AND lease_token = ?2";

const RETRY: &str = "UPDATE outlast_outbox \
     SET available_at = unixepoch('subsec') + ?3, last_error = ?4, \
         lease_token = NULL, lease_until = NULL \
     WHERE id = ?1 AND lease_token = ?2";

struct Claim {
    row: i64,
    message: Message,
    lease_token: String,
}

const CLAIM: &str = "UPDATE outlast_outbox \
     SET lease_token = ?1, lease_until = unixepoch('subsec') + ?2, attempts = attempts + 1 \
     WHERE id IN (SELECT h.id FROM outlast_outbox h \
         WHERE h.kind IN (SELECT value FROM json_each(?3)) \
           AND h.available_at <= unixepoch('subsec') \
           AND (h.lease_until IS NULL OR h.lease_until <= unixepoch('subsec')) \
           AND NOT EXISTS (SELECT 1 FROM outlast_outbox e WHERE e.key = h.key AND e.id < h.id) \
         ORDER BY h.id LIMIT ?4) \
     RETURNING id, message_id, key, kind, payload, attempts";

/// Stores a message of `kind` for `key` and returns its message id.
///
/// Pass the caller's transaction as `executor` so that the message commits
/// or rolls back with the rest of the caller's work. SQLite lets one
/// transaction write at a time, so the messages of a key are in the order
/// of the commits that published them, without a lock of their own.
pub async fn publish<'c, P>(
    executor: impl SqliteExecutor<'c>,
    key: &str,
    kind: &str,
    payload: &P,
) -> Result<Uuid, sqlx::Error>
where
    P: Serialize + ?Sized,
{
    let message_id = Uuid::new_v4();
    let payload =
        serde_json::to_string(payload).map_err(|error| sqlx::Error::Encode(error.into()))?;
    sqlx::query(
        "INSERT INTO outlast_outbox (message_id, key, kind, payload) VALUES (?1, ?2, ?3, ?4)",
    )
    .bind(message_id.to_string())
    .bind(key)
    .bind(kind)
    .bind(payload)
    .execute(executor)
    .await?;
    Ok(message_id)
}

/// Takes the oldest message of a key, one at a time, and sends it.
pub struct Dispatcher<T> {
    pool: SqlitePool,
    transport: T,
    config: DispatcherConfig,
    kinds: String,
    panics: Panics,
    wake: Wake,
}

impl<T: Transport> Dispatcher<T> {
    /// A dispatcher that takes messages from `pool` and hands them to
    /// `transport`.
    pub fn new(pool: SqlitePool, transport: T, config: DispatcherConfig) -> Self {
        let kinds = serde_json::to_string(&transport.kinds()).unwrap_or_else(|_| "[]".to_owned());
        Dispatcher {
            pool,
            transport,
            config,
            kinds,
            panics: Panics::default(),
            wake: Wake::new(),
        }
    }

    /// The panics that [`Dispatcher::run`] outlived.
    pub fn panics(&self) -> Panics {
        self.panics.clone()
    }

    /// The handle that tells this dispatcher to look for messages now. Take
    /// it before the dispatcher moves into its task.
    pub fn wake(&self) -> Wake {
        self.wake.clone()
    }

    /// Takes one message that can be sent, if there is one, and sends it. A
    /// panic of the transport unwinds into the caller, and the message waits
    /// for its lease to end.
    pub async fn run_once(&self) -> Result<Option<Outcome>, sqlx::Error> {
        self.step(false).await
    }

    /// Sends messages until `shutdown` completes, as many at once as
    /// `DispatcherConfig::concurrency` says and never two of one key. It
    /// deletes the messages it sent, stores the retries of the ones that
    /// failed and takes the next ones in one transaction. When nothing can
    /// be sent it waits for `DispatcherConfig::poll_interval` or a [`Wake`].
    /// The sends that have started finish and their results are stored
    /// before it returns. A panic of the transport is retried like an
    /// error.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        let at_most = self.config.concurrency.max(1);
        let mut shutdown = pin!(shutdown);
        let mut finished: Vec<(Claim, Result<(), String>)> = Vec::new();
        let mut stopping = false;
        loop {
            let take = if stopping { 0 } else { at_most };
            let claimed = match self.settle_and_claim(&finished, take).await {
                Ok(claimed) => {
                    finished.clear();
                    claimed
                }
                Err(error) => {
                    tracing::warn!(%error, "outlast sqlite outbox step failed");
                    if stopping {
                        return;
                    }
                    Vec::new()
                }
            };
            if stopping && finished.is_empty() {
                return;
            }
            if claimed.is_empty() {
                tokio::select! {
                    biased;
                    () = &mut shutdown, if !stopping => stopping = true,
                    () = self.wake.notified(), if !stopping => {}
                    () = tokio::time::sleep(self.config.poll_interval) => {}
                }
                continue;
            }
            finished = futures_util::future::join_all(claimed.into_iter().map(|claim| async move {
                let sent = self.send(&claim.message, true).await.map_err(|error| {
                    let error = error.to_string();
                    tracing::warn!(message = %claim.message.id, attempt = claim.message.attempt, %error, "outbox transport failed");
                    error
                });
                (claim, sent)
            }))
            .await;
            if !stopping && futures_util::FutureExt::now_or_never(shutdown.as_mut()).is_some() {
                stopping = true;
            }
        }
    }

    async fn settle_and_claim(
        &self,
        finished: &[(Claim, Result<(), String>)],
        at_most: usize,
    ) -> Result<Vec<Claim>, sqlx::Error> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        for (claim, sent) in finished {
            match sent {
                Ok(()) => {
                    sqlx::query(DELETE)
                        .bind(claim.row)
                        .bind(&claim.lease_token)
                        .execute(&mut *tx)
                        .await?
                }
                Err(error) => {
                    sqlx::query(RETRY)
                        .bind(claim.row)
                        .bind(&claim.lease_token)
                        .bind(
                            self.config
                                .backoff
                                .delay(claim.message.attempt)
                                .as_secs_f64(),
                        )
                        .bind(error)
                        .execute(&mut *tx)
                        .await?
                }
            };
        }
        let claimed = if at_most == 0 {
            Vec::new()
        } else {
            self.claim(&mut *tx, at_most).await?
        };
        tx.commit().await?;
        Ok(claimed)
    }

    async fn claim(
        &self,
        executor: impl SqliteExecutor<'_>,
        at_most: usize,
    ) -> Result<Vec<Claim>, sqlx::Error> {
        let lease_token = Uuid::new_v4().to_string();
        let rows = sqlx::query(CLAIM)
            .bind(&lease_token)
            .bind(self.config.lease.as_secs_f64())
            .bind(&self.kinds)
            .bind(i64::try_from(at_most).unwrap_or(i64::MAX))
            .fetch_all(executor)
            .await?;
        let mut claims = Vec::with_capacity(rows.len());
        for row in rows {
            let message_id: String = row.try_get(1)?;
            let payload: String = row.try_get(4)?;
            let attempts: i64 = row.try_get(5)?;
            claims.push(Claim {
                row: row.try_get(0)?,
                message: Message {
                    id: Uuid::parse_str(&message_id)
                        .map_err(|error| sqlx::Error::Decode(error.into()))?,
                    key: row.try_get(2)?,
                    kind: row.try_get(3)?,
                    payload: serde_json::from_str(&payload)
                        .map_err(|error| sqlx::Error::Decode(error.into()))?,
                    attempt: u32::try_from(attempts).unwrap_or(u32::MAX),
                },
                lease_token: lease_token.clone(),
            });
        }
        claims.sort_by_key(|claim| claim.row);
        Ok(claims)
    }

    async fn send(
        &self,
        message: &Message,
        outliving_panics: bool,
    ) -> Result<(), crate::outbox::BoxError> {
        if outliving_panics {
            match self.panics.caught(self.transport.send(message)).await {
                Ok(sent) => sent,
                Err(panicked) => Err(panicked.into()),
            }
        } else {
            self.transport.send(message).await
        }
    }

    async fn step(&self, outliving_panics: bool) -> Result<Option<Outcome>, sqlx::Error> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let claim = self.claim(&mut *tx, 1).await?.pop();
        tx.commit().await?;
        let Some(Claim {
            row: id,
            message,
            lease_token,
        }) = claim
        else {
            return Ok(None);
        };
        match self.send(&message, outliving_panics).await {
            Ok(()) => {
                let deleted = sqlx::query(DELETE)
                    .bind(id)
                    .bind(&lease_token)
                    .execute(&self.pool)
                    .await?;
                Ok(Some(if deleted.rows_affected() == 1 {
                    Outcome::Delivered(message.id)
                } else {
                    Outcome::Fenced(message.id)
                }))
            }
            Err(error) => {
                let retry_in = self.config.backoff.delay(message.attempt);
                let error = error.to_string();
                tracing::warn!(message = %message.id, attempt = message.attempt, %error, "outbox transport failed");
                let updated = sqlx::query(RETRY)
                    .bind(id)
                    .bind(&lease_token)
                    .bind(retry_in.as_secs_f64())
                    .bind(error)
                    .execute(&self.pool)
                    .await?;
                Ok(Some(if updated.rows_affected() == 1 {
                    Outcome::Retrying {
                        id: message.id,
                        attempt: message.attempt,
                        retry_in,
                    }
                } else {
                    Outcome::Fenced(message.id)
                }))
            }
        }
    }
}
