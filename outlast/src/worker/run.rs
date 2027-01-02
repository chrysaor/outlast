use std::any::Any;
use std::fmt::{self, Display};
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
#[cfg(any(feature = "deadline", feature = "projection"))]
use std::time::Duration;

/// The number of panics that workers outlived. Every clone reads and adds to
/// the same number, so the process that runs a worker can keep a clone and
/// serve the number as a metric.
///
/// The number starts at 0 with the process and only grows.
#[derive(Clone, Debug, Default)]
pub struct Panics(Arc<AtomicU64>);

impl Panics {
    /// The panics outlived so far.
    pub fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Awaits `future`. A panic inside it is counted, logged through
    /// `tracing` as an error and returned as [`Panicked`] instead of
    /// unwinding into the caller.
    ///
    /// The future is dropped where it panicked. What it shared with the rest
    /// of the process, such as a lock it held, is left as the panic left it.
    /// A process built with `panic = "abort"` ends at the panic, and nothing
    /// is caught.
    ///
    /// The `run` of each worker of this crate does this for itself. Use it
    /// to keep a loop of your own alive, one that calls `run_once` or does
    /// other work, and to count its panics in the same metric:
    ///
    /// ```
    /// use outlast::outbox::Panics;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let panics = Panics::default();
    ///
    /// let step = panics.caught(async { panic!("a bad row") }).await;
    ///
    /// let error = step.map(|()| "done").unwrap_err();
    /// assert_eq!(error.to_string(), "panicked: a bad row");
    /// assert_eq!(panics.count(), 1);
    /// # }
    /// ```
    pub async fn caught<F: Future>(&self, future: F) -> Result<F::Output, Panicked> {
        let mut future = pin!(future);
        let outcome = poll_fn(|context| {
            match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(context))) {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
                Err(payload) => Poll::Ready(Err(Panicked::from_payload(payload.as_ref()))),
            }
        })
        .await;
        if let Err(panic) = &outcome {
            self.0.fetch_add(1, Ordering::Relaxed);
            tracing::error!(panic = panic.message(), "outlast worker outlived a panic");
        }
        outcome
    }
}

/// The error that stands for a panic that [`Panics::caught`] caught. It is
/// displayed as `panicked: ` and the message of the panic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panicked(String);

impl Panicked {
    /// The message of the panic, or a placeholder when the panic carried a
    /// value that is not a string.
    pub fn message(&self) -> &str {
        &self.0
    }

    fn from_payload(payload: &(dyn Any + Send)) -> Panicked {
        let message = payload
            .downcast_ref::<&str>()
            .map(|message| (*message).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic without a message".to_owned());
        Panicked(message)
    }
}

impl Display for Panicked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "panicked: {}", self.0)
    }
}

impl std::error::Error for Panicked {}

/// Calls `step` until `shutdown` completes.
///
/// `step` processes at most one item and returns `Ok(Some(_))` when it did.
/// After `Ok(None)`, after an error, which is logged through `tracing`, or
/// after a panic, which is counted in `panics`, the loop waits
/// `poll_interval` before it calls `step` again. A step that has started
/// always finishes before the loop returns.
#[cfg(any(feature = "deadline", feature = "projection"))]
#[cfg_attr(not(feature = "projection"), allow(dead_code))]
pub(crate) async fn run_until<T, E, F, Fut>(
    poll_interval: Duration,
    shutdown: impl Future<Output = ()>,
    panics: &Panics,
    mut step: F,
) where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<T>, E>>,
{
    run_paced(poll_interval, shutdown, panics, None, || {
        let stepped = step();
        async move {
            stepped
                .await
                .map(|outcome| outcome.map_or(Duration::MAX, |_| Duration::ZERO))
        }
    })
    .await;
}

/// Calls `step` until `shutdown` completes, and waits after each step as
/// long as the step returns, but never longer than `poll_interval`. A wake
/// can shorten a successful step's wait. After an
/// error, which is logged through `tracing`, or a panic, which is counted in
/// `panics`, it waits `poll_interval`. A step that has started always
/// finishes before the loop returns.
#[cfg(any(feature = "deadline", feature = "projection"))]
pub(crate) async fn run_paced<E, F, Fut>(
    poll_interval: Duration,
    shutdown: impl Future<Output = ()>,
    panics: &Panics,
    wake: Option<&tokio::sync::Notify>,
    mut step: F,
) where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Duration, E>>,
{
    tokio::pin!(shutdown);
    loop {
        let (wait, signal) = match panics.caught(async { step().await }).await {
            Ok(Ok(wait)) => (wait, wake),
            Ok(Err(error)) => {
                tracing::warn!(%error, "outlast worker step failed");
                (poll_interval, None)
            }
            Err(_) => (poll_interval, None),
        };
        let pause = wait.min(poll_interval);
        tokio::select! {
            biased;
            () = &mut shutdown => return,
            () = tokio::time::sleep(pause) => {}
            () = async {
                match signal {
                    Some(signal) => signal.notified().await,
                    None => std::future::pending().await,
                }
            }, if !pause.is_zero() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[cfg(feature = "deadline")]
    #[tokio::test(start_paused = true)]
    async fn wakes_coalesce_and_do_not_skip_the_wait_after_an_error() {
        let wake = tokio::sync::Notify::new();
        let stop = tokio::sync::Notify::new();
        let poll = Duration::from_secs(30);
        let began = tokio::time::Instant::now();
        let mut calls = Vec::new();
        run_paced(
            poll,
            stop.notified(),
            &Panics::default(),
            Some(&wake),
            || {
                calls.push(began.elapsed());
                let result = match calls.len() {
                    1 => {
                        wake.notify_one();
                        wake.notify_one();
                        Err("unavailable")
                    }
                    4 => {
                        wake.notify_one();
                        stop.notify_one();
                        Ok(poll)
                    }
                    _ => Ok(poll),
                };
                std::future::ready(result)
            },
        )
        .await;
        assert_eq!(calls, [Duration::ZERO, poll, poll, poll * 2]);
    }

    #[cfg(feature = "deadline")]
    #[tokio::test(start_paused = true)]
    async fn the_paced_loop_waits_what_the_step_asks_but_no_longer_than_the_poll_interval() {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let seen = calls.clone();
        let mut stop = Some(stop);
        let began = tokio::time::Instant::now();

        run_paced(
            Duration::from_secs(10),
            async {
                let _ = stopped.await;
            },
            &Panics::default(),
            None,
            move || {
                let mut seen = seen.lock().unwrap();
                seen.push(began.elapsed());
                let asked = match seen.len() {
                    1 => Duration::from_millis(300),
                    2 => Duration::MAX,
                    _ => {
                        let _ = stop.take().map(|s| s.send(()));
                        Duration::ZERO
                    }
                };
                async move { Ok::<_, String>(asked) }
            },
        )
        .await;

        let calls = calls.lock().unwrap();
        assert_eq!(
            *calls,
            [
                Duration::ZERO,
                Duration::from_millis(300),
                Duration::from_millis(10_300)
            ]
        );
    }

    #[cfg(any(feature = "deadline", feature = "projection"))]
    #[tokio::test(start_paused = true)]
    async fn the_loop_works_without_pause_while_there_is_work_and_stops_on_shutdown() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let counted = calls.clone();
        let mut stop = Some(stop);

        run_until(
            Duration::from_secs(3600),
            async {
                let _ = stopped.await;
            },
            &Panics::default(),
            move || {
                let n = counted.fetch_add(1, Ordering::SeqCst);
                if n == 2 {
                    let _ = stop.take().map(|s| s.send(()));
                }
                async move { Ok::<_, String>((n < 2).then_some(())) }
            },
        )
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[cfg(any(feature = "deadline", feature = "projection"))]
    #[tokio::test(start_paused = true)]
    async fn a_step_that_has_started_finishes_when_the_shutdown_comes_in_its_middle() {
        let finished = Arc::new(AtomicUsize::new(0));
        let counted = finished.clone();

        run_until(
            Duration::from_secs(3600),
            tokio::time::sleep(Duration::from_secs(1)),
            &Panics::default(),
            move || {
                let counted = counted.clone();
                async move {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, String>(Some(()))
                }
            },
        )
        .await;

        assert_eq!(finished.load(Ordering::SeqCst), 1);
    }

    #[cfg(any(feature = "deadline", feature = "projection"))]
    #[tokio::test(start_paused = true)]
    async fn a_step_that_panics_is_counted_and_called_again_after_the_poll_interval() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let counted = calls.clone();
        let mut stop = Some(stop);
        let panics = Panics::default();
        let began = tokio::time::Instant::now();

        run_until(
            Duration::from_secs(3600),
            async {
                let _ = stopped.await;
            },
            &panics,
            move || {
                let n = counted.fetch_add(1, Ordering::SeqCst);
                assert!(n != 0, "the step panicked before its future");
                if n == 3 {
                    let _ = stop.take().map(|s| s.send(()));
                }
                async move {
                    assert!(n != 1, "the step panicked in its future");
                    if n == 2 {
                        std::panic::panic_any(7);
                    }
                    Ok::<_, String>(Some(()))
                }
            },
        )
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(panics.count(), 3);
        assert_eq!(began.elapsed(), Duration::from_secs(3 * 3600));
    }

    #[tokio::test]
    async fn a_caught_panic_is_an_error_with_its_message_and_every_clone_counts_it() {
        let panics = Panics::default();
        let clone = panics.clone();

        let fine = panics.caught(async { 1 }).await;
        let literal: Result<(), _> = panics.caught(async { panic!("a literal") }).await;
        let formatted: Result<(), _> = panics.caught(async { panic!("number {}", 2) }).await;
        let other: Result<(), _> = panics.caught(async { std::panic::panic_any(3) }).await;

        assert_eq!(fine, Ok(1));
        assert_eq!(literal.unwrap_err().to_string(), "panicked: a literal");
        assert_eq!(formatted.unwrap_err().to_string(), "panicked: number 2");
        assert_eq!(
            other.unwrap_err().to_string(),
            "panicked: a panic without a message"
        );
        assert_eq!(clone.count(), 3);
    }
}
