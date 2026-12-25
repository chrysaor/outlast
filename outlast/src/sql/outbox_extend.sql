UPDATE outlast_outbox
SET lease_until = now() + make_interval(secs => $3)
WHERE id = ANY(ARRAY(
    SELECT o.id FROM outlast_outbox o
    JOIN unnest($1::bigint[], $2::uuid[]) AS held(id, token)
      ON o.id = held.id AND o.lease_token = held.token
    FOR UPDATE OF o SKIP LOCKED))
