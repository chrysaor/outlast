UPDATE outlast_outbox o
SET lease_token = $1, lease_until = now() + make_interval(secs => $2),
    attempts = o.attempts + 1
WHERE o.id = ANY(ARRAY(
    SELECT h.id FROM outlast_outbox h
    WHERE h.id <= (
        SELECT CASE WHEN min(key) = max(key) THEN min(id) ELSE max(id) END
        FROM outlast_outbox)
      AND h.kind = ANY($3) AND h.available_at <= (SELECT now())
      AND (h.lease_until IS NULL OR h.lease_until <= (SELECT now()))
      AND NOT EXISTS (
          SELECT 1 FROM outlast_outbox e WHERE e.key = h.key AND e.id < h.id)
    ORDER BY h.id LIMIT $4 FOR UPDATE SKIP LOCKED))
RETURNING o.id, o.message_id, o.key, o.kind, o.payload, o.attempts
