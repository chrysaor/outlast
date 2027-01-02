UPDATE outlast_outbox o
SET lease_token = $1, lease_until = now() + make_interval(secs => $2),
    attempts = o.attempts + 1
WHERE o.id = ANY((
    WITH RECURSIVE heads AS (
        (SELECT key, id, 1 AS n FROM outlast_outbox ORDER BY key, id LIMIT 1)
        UNION ALL
        SELECT next_key.key, next_key.id, heads.n + 1
        FROM heads CROSS JOIN LATERAL (
            SELECT key, id FROM outlast_outbox WHERE key > heads.key
            ORDER BY key, id LIMIT 1
        ) AS next_key
        WHERE heads.n < 33
    )
    SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM heads WHERE n = 33) THEN ARRAY(
        SELECT head.id FROM outlast_outbox head
        WHERE head.id = ANY(ARRAY(SELECT id FROM heads))
          AND head.kind = ANY($3) AND head.available_at <= (SELECT now())
          AND (head.lease_until IS NULL OR head.lease_until <= (SELECT now()))
        ORDER BY head.id LIMIT $4 FOR UPDATE SKIP LOCKED
    ) ELSE ARRAY(
        SELECT h.id FROM outlast_outbox h
        WHERE h.kind = ANY($3) AND h.available_at <= (SELECT now())
          AND (h.lease_until IS NULL OR h.lease_until <= (SELECT now()))
          AND NOT EXISTS (
              SELECT 1 FROM outlast_outbox e WHERE e.key = h.key AND e.id < h.id)
        ORDER BY h.id LIMIT $4 FOR UPDATE SKIP LOCKED
    ) END
)::bigint[])
RETURNING o.id, o.message_id, o.key, o.kind, o.payload, o.attempts
