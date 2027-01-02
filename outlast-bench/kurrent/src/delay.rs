use super::*;

const INSTALL: &str = include_str!("append.sql");
const CALL: &str = "SELECT bench_append($1,$2,$3,$4,$5,$6,$7)";

async fn insert(
    conn: &mut sqlx::PgConnection,
    sql: &'static str,
    stream: &Stream,
    version: i64,
    batch: &[NewEvent],
) -> i64 {
    sqlx::query_scalar(sql)
        .bind(&stream.kind)
        .bind(&stream.id)
        .bind(version)
        .bind(batch.iter().map(|e| e.id).collect::<Vec<_>>())
        .bind(batch.iter().map(|e| &e.event_type).collect::<Vec<_>>())
        .bind(batch.iter().map(|e| &e.payload).collect::<Vec<_>>())
        .bind(batch.iter().map(|e| &e.metadata).collect::<Vec<_>>())
        .fetch_one(conn)
        .await
        .unwrap()
}

mod proxy;

const SQL: &str = "WITH inserted AS (
    INSERT INTO outlast_event
        (stream_kind, stream_id, version, event_id, event_type, payload, metadata)
    SELECT $1, $2, $3::bigint + ordinal, id, kind, body, meta
    FROM unnest($4::uuid[], $5::text[], $6::jsonb[], $7::jsonb[])
        WITH ORDINALITY AS e(id, kind, body, meta, ordinal)
    ORDER BY ordinal RETURNING 1)
    SELECT count(*) FROM inserted";

const SAMPLES: usize = 100;
const ORDERS: usize = 10;

#[derive(Clone, Copy)]
enum Path {
    Outlast,
    Function,
    Sql,
    Kurrent,
}

impl Path {
    fn name(self) -> &'static str {
        match self {
            Self::Outlast => "outlast",
            Self::Function => "function",
            Self::Sql => "sql",
            Self::Kurrent => "kurrentdb",
        }
    }
}

async fn measure(
    pool: &PgPool,
    client: &Client,
    path: Path,
    count: usize,
    round: usize,
) -> (f64, Vec<u64>) {
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(WORKERS));
    let start = std::sync::Arc::new(std::sync::OnceLock::new());
    let (_, latencies) = run(|worker| {
        let pool = pool.clone();
        let client = client.clone();
        let barrier = barrier.clone();
        let start = start.clone();
        async move {
            let mut times = Vec::with_capacity(SAMPLES);
            for i in 0..SAMPLES + ORDERS {
                if i == ORDERS {
                    tokio::time::timeout(Duration::from_secs(60), barrier.wait())
                        .await
                        .expect("all workers finish warmup");
                    start.get_or_init(Instant::now);
                }
                let stream =
                    Stream::new("order", format!("{round}-{count}-{worker}-{}", i % ORDERS));
                let version = (i / ORDERS * count) as u64;
                let lines: Vec<_> = (0..count)
                    .map(|k| {
                        json!({
                            "sku": format!("sku-{worker}-{k}"),
                            "quantity": 2, "unit_cents": 1299, "line": version + k as u64 + 1
                        })
                    })
                    .collect();
                let next = version + count as u64;
                let began;
                if matches!(path, Path::Kurrent) {
                    let batch: Vec<_> = lines
                        .iter()
                        .map(|line| EventData::json("line-added", line).unwrap())
                        .collect();
                    let expected = if version == 0 {
                        StreamState::NoStream
                    } else {
                        StreamState::StreamRevision(version - 1)
                    };
                    began = Instant::now();
                    let result = client
                        .append_to_stream(
                            stream.id,
                            &AppendToStreamOptions::default().stream_state(expected),
                            batch,
                        )
                        .await
                        .unwrap();
                    assert_eq!(result.next_expected_version + 1, next);
                } else {
                    let batch: Vec<_> = lines
                        .iter()
                        .map(|line| NewEvent::new("line-added", line).unwrap())
                        .collect();
                    let expected = if version == 0 {
                        Expected::NoStream
                    } else {
                        Expected::Version(version)
                    };
                    began = Instant::now();
                    let mut tx = pool.begin().await.unwrap();
                    if matches!(path, Path::Outlast) {
                        assert_eq!(
                            events::append(&mut tx, &stream, expected, &batch)
                                .await
                                .unwrap(),
                            events::Appended::Written { version: next }
                        );
                    } else {
                        let sql = if matches!(path, Path::Function) {
                            CALL
                        } else {
                            SQL
                        };
                        assert_eq!(
                            insert(&mut tx, sql, &stream, version as i64, &batch).await,
                            count as i64
                        );
                    }
                    tx.commit().await.unwrap();
                }
                if i >= ORDERS {
                    times.push(began.elapsed().as_micros() as u64);
                }
            }
            times
        }
    })
    .await;
    (start.get().unwrap().elapsed().as_secs_f64(), latencies)
}

pub(super) async fn compare() {
    let db = start(outlast::migrations().iter().map(|m| m.sql), false).await;
    let direct = db.pool().await;
    sqlx::raw_sql(INSTALL).execute(&direct).await.unwrap();
    let (container, _) = kurrentdb().await;
    let host = container.get_host().await.unwrap().to_string();
    let port = container.get_host_port_ipv4(2113).await.unwrap();
    println!("{WORKERS} workers x {SAMPLES} measured appends over {ORDERS} orders each");
    println!("part          system          rate                p50       p95      p99 (ms)");
    let mut paths = [Path::Outlast, Path::Function, Path::Sql, Path::Kurrent];
    for (round, ms) in [0, 2, 5, 5, 2, 0].into_iter().enumerate() {
        let delay = Duration::from_millis(ms);
        let options = direct.connect_options();
        let pg = proxy::listen(options.get_host().to_owned(), options.get_port(), delay).await;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(WORKERS as u32)
            .test_before_acquire(false)
            .connect_with((*options).clone().host("127.0.0.1").port(pg))
            .await
            .unwrap();
        let grpc = proxy::listen(host.clone(), port, delay).await;
        let client = Client::new(
            format!("kurrentdb://127.0.0.1:{grpc}?tls=false")
                .parse()
                .unwrap(),
        )
        .unwrap();
        println!("round {} added response delay {ms} ms", round + 1);
        for count in [1, BATCH] {
            for path in paths {
                let (seconds, times) = measure(&pool, &client, path, count, round).await;
                if !matches!(path, Path::Kurrent) {
                    let valid: (i64, bool) = sqlx::query_as(
                        "SELECT count(*), bool_and(version = (payload->>'line')::bigint)
                         FROM outlast_event",
                    )
                    .fetch_one(&direct)
                    .await
                    .unwrap();
                    assert!(valid.1);
                    assert_eq!(valid.0 as usize, WORKERS * (SAMPLES + ORDERS) * count);
                    sqlx::query("TRUNCATE outlast_event")
                        .execute(&direct)
                        .await
                        .unwrap();
                }
                print(
                    &format!("append-{count}"),
                    path.name(),
                    "append",
                    times.len(),
                    seconds,
                    &times,
                );
            }
        }
        pool.close().await;
        if round == 2 {
            paths.reverse();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn batch_conflicts_leave_no_prefix_and_the_transaction_can_continue() {
        let db = start(outlast::migrations().iter().map(|m| m.sql), false).await;
        let pool = db.pool().await;
        sqlx::raw_sql(INSTALL).execute(&pool).await.unwrap();
        let stream = Stream::new("order", "test");
        let mut tx = pool.begin().await.unwrap();
        let event = NewEvent::new("reserved", &1).unwrap();
        let batch = [event.clone(), event];
        assert_eq!(insert(&mut tx, CALL, &stream, 0, &batch).await, 0);
        let batch = [
            NewEvent::new("reserved", &1).unwrap(),
            NewEvent::new("reserved", &2).unwrap(),
        ];
        assert_eq!(insert(&mut tx, CALL, &stream, 0, &batch).await, 2);
        assert_eq!(insert(&mut tx, CALL, &stream, 2, &batch).await, 0);
        let fresh = [NewEvent::new("reserved", &3).unwrap()];
        assert_eq!(insert(&mut tx, CALL, &stream, 0, &fresh).await, 0);
        let rows = events::read_stream(&mut *tx, &stream, 0, 10).await.unwrap();
        assert_eq!(rows.len(), 2);
        for (row, event) in rows.iter().zip(batch) {
            assert_eq!(row.id, event.id);
            assert_eq!(row.payload, event.payload);
        }
        tx.rollback().await.unwrap();
        assert!(
            events::read_stream(&pool, &stream, 0, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
