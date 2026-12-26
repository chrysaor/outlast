use super::*;
use outlast::deadline;

async fn fixed_clock_database() -> Postgres {
    const CLOCK: &str = "CREATE SCHEMA clock;
        CREATE FUNCTION clock.now() RETURNS timestamptz LANGUAGE sql STABLE
        AS $$SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00'$$";
    let migrations = outlast::migrations();
    Postgres::start_with(
        [CLOCK]
            .into_iter()
            .chain(migrations.iter().map(|m| m.sql))
            .chain([REFUNDS]),
        &[("search_path", "public,clock,pg_catalog")],
    )
    .await
}

async fn counts(pool: &PgPool) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT count(*) FROM outlast_outbox),
                           (SELECT count(*) FROM refunds),
                           (SELECT count(*) FROM outlast_deadline)",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn only_a_human_can_approve_the_current_revision() -> Result<(), BoxError> {
    let db = fixed_clock_database().await;
    let pool = db.pool().await;
    prepare(&pool, "a", 100, 3600).await?;
    let edit = Uuid::new_v4();
    let _ = submit(&pool, "a", edit, Action::Revise(200)).await?;
    assert_eq!(
        submit(&pool, "a", edit, Action::Revise(200)).await?,
        Delivery::Duplicate
    );
    for (id, actor, revision) in [
        ("a", Actor::Assistant, 2),
        ("a", Actor::Human, 1),
        ("b", Actor::Human, 2),
    ] {
        approve(&pool, id, actor, revision).await?;
    }
    assert_eq!(counts(&pool).await, (0, 0, 1));
    approve(&pool, "a", Actor::Human, 2).await?;
    approve(&pool, "a", Actor::Human, 2).await?;
    assert_eq!(counts(&pool).await, (1, 0, 0));
    let State::Pending(command) = state(&pool, "a").await? else {
        panic!()
    };
    assert_eq!(
        (
            command.terms.request.as_str(),
            command.terms.revision,
            command.terms.amount
        ),
        ("a", 2, 200)
    );
    Ok(())
}

#[tokio::test]
async fn restart_and_lost_reply_leave_one_refund() -> Result<(), BoxError> {
    let db = fixed_clock_database().await;
    let command = recover(&db).await?;
    let pool = db.pool().await;
    assert_eq!(counts(&pool).await, (0, 1, 0));
    assert_eq!(state(&pool, "r").await?, State::Paid(command.clone()));
    assert_eq!(
        submit(&pool, "r", Uuid::new_v4(), Action::Paid(command)).await?,
        Delivery::Ended
    );
    assert_eq!(counts(&pool).await, (0, 1, 0));
    Ok(())
}

#[tokio::test]
async fn a_late_worker_cannot_let_approval_through() -> Result<(), BoxError> {
    let db = fixed_clock_database().await;
    let pool = db.pool().await;
    prepare(&pool, "r", 100, 0).await?;
    let mut tx = pool.begin().await?;
    let pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM outlast_saga WHERE id = 'r' FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
    let worker = DeadlineWorker::new(
        db.pool().await,
        Timeouts::new(Refund),
        WorkerConfig::default(),
    );
    let expiry = tokio::spawn(async move { worker.run_once().await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
        )
        .bind(pid)
        .fetch_one(&pool)
        .await
        .unwrap()
        {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let _ = record(&mut tx, "r", Uuid::new_v4(), Action::Approved(1)).await?;
    tx.commit().await?;
    assert!(matches!(expiry.await??, Some(deadline::Outcome::Fenced(_))));
    assert!(matches!(state(&pool, "r").await?, State::Expired(_)));
    assert_eq!(counts(&pool).await, (0, 0, 0));
    Ok(())
}

#[tokio::test]
async fn an_operator_retries_the_failed_deadline() -> Result<(), BoxError> {
    let db = fixed_clock_database().await;
    let pool = db.pool().await;
    prepare(&pool, "r", 100, 0).await?;
    sqlx::query(
        "ALTER TABLE outlast_saga ADD CONSTRAINT simulated_failure CHECK (ended_at IS NULL)",
    )
    .execute(&pool)
    .await?;
    let mut config = WorkerConfig::default();
    config.max_attempts = 1;
    let worker = DeadlineWorker::new(pool.clone(), Timeouts::new(Refund), config);
    let Some(deadline::Outcome::Failed(id)) = worker.run_once().await? else {
        panic!()
    };
    let failed = deadline::failed(&pool, 10).await?;
    assert_eq!(failed[0].id, id);
    assert!(matches!(state(&pool, "r").await?, State::Waiting(_)));
    sqlx::query("ALTER TABLE outlast_saga DROP CONSTRAINT simulated_failure")
        .execute(&pool)
        .await?;
    assert!(deadline::run_again(&pool, id).await?);
    assert_eq!(
        worker.run_once().await?,
        Some(deadline::Outcome::Completed(id))
    );
    assert_eq!(
        approve(&pool, "r", Actor::Human, 1).await?,
        Some(Delivery::Ended)
    );
    assert!(matches!(state(&pool, "r").await?, State::Expired(_)));
    assert_eq!(counts(&pool).await, (0, 0, 0));
    Ok(())
}

#[tokio::test]
async fn rollback_keeps_the_wait_and_a_wrong_reply_cannot_end_it() -> Result<(), BoxError> {
    let db = fixed_clock_database().await;
    let pool = db.pool().await;
    prepare(&pool, "r", 100, 3600).await?;
    let approval = Uuid::new_v4();
    let mut tx = pool.begin().await?;
    let _ = record(&mut tx, "r", approval, Action::Approved(1)).await?;
    tx.rollback().await?;
    assert_eq!(counts(&pool).await, (0, 0, 1));
    assert!(matches!(state(&pool, "r").await?, State::Waiting(_)));
    let _ = submit(&pool, "r", approval, Action::Approved(1)).await?;
    let State::Pending(command) = state(&pool, "r").await? else {
        panic!()
    };
    let mut wrong = command.clone();
    wrong.operation = Uuid::new_v4().to_string();
    let _ = submit(&pool, "r", Uuid::new_v4(), Action::Paid(wrong)).await?;
    assert_eq!(state(&pool, "r").await?, State::Pending(command.clone()));
    let receiver = Receiver {
        pool: pool.clone(),
        lose_reply: false,
    };
    receiver.apply(&command).await?;
    let mut conflict = command;
    conflict.terms.amount += 1;
    assert!(receiver.apply(&conflict).await.is_err());
    assert_eq!(counts(&pool).await, (1, 1, 0));
    Ok(())
}
