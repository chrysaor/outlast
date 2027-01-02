use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::{Notify, mpsc};

pub(crate) const SPACING: Duration = Duration::from_millis(5);

pub(crate) async fn listen(
    pool: &PgPool,
    channel: &'static str,
    wake: &Notify,
    shutdown: impl Future<Output = ()>,
) -> Result<(), sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(channel).await?;
    let mut shutdown = pin!(shutdown);
    loop {
        let heard = tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            heard = listener.try_recv() => heard,
        };
        wake.notify_one();
        if heard.is_err() {
            tokio::select! {
                biased;
                () = &mut shutdown => return Ok(()),
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }
}

pub(crate) fn sender(pool: PgPool, channel: &'static str) -> mpsc::Sender<()> {
    let (asked, mut asks) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        while asks.recv().await.is_some() {
            if let Err(error) = sqlx::query("SELECT pg_notify($1, '')")
                .bind(channel)
                .execute(&pool)
                .await
            {
                tracing::warn!(%error, channel, "notify failed, the worker will poll again");
            }
            tokio::time::sleep(SPACING).await;
        }
    });
    asked
}
