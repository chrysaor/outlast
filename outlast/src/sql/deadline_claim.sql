WITH taken AS (
    UPDATE outlast_deadline d
    SET lease_token = $1, lease_until = now() + make_interval(secs => $2),
        attempts = d.attempts + 1
    WHERE d.id = ANY(ARRAY(
        SELECT id FROM outlast_deadline
        WHERE failed_at IS NULL AND due_at <= now() AND kind = ANY($3)
          AND (lease_until IS NULL OR lease_until <= now())
        ORDER BY due_at LIMIT $4 FOR UPDATE SKIP LOCKED))
    RETURNING d.id, d.kind, d.payload, d.attempts)
SELECT id, kind, payload, attempts, NULL::float8 FROM taken
UNION ALL
SELECT NULL, NULL, NULL, NULL, EXTRACT(EPOCH FROM min(due_at) - now())::float8
FROM outlast_deadline
WHERE failed_at IS NULL AND kind = ANY($3)
  AND due_at > now() AND due_at <= now() + make_interval(secs => $5)
