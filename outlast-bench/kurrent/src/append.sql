CREATE FUNCTION bench_append(text, text, bigint, uuid[], text[], jsonb[], jsonb[])
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    head_version bigint;
    head_transaction bigint;
    written bigint;
BEGIN
    SELECT version, transaction_id INTO head_version, head_transaction
    FROM outlast_event WHERE stream_kind = $1 AND stream_id = $2
    ORDER BY version DESC LIMIT 1;

    IF COALESCE(head_version, 0) <> $3 OR EXISTS (
        SELECT FROM unnest($4) AS wanted(id)
        JOIN outlast_event ON event_id = wanted.id
    ) THEN
        RETURN 0;
    END IF;

    INSERT INTO outlast_event
        (stream_kind, stream_id, transaction_id, version, event_id, event_type, payload, metadata)
    SELECT $1, $2, GREATEST(head_transaction, pg_current_xact_id()::text::bigint),
           $3 + ordinal, id, kind, body, meta
    FROM unnest($4, $5, $6, $7) WITH ORDINALITY AS e(id, kind, body, meta, ordinal)
    ORDER BY ordinal;
    GET DIAGNOSTICS written = ROW_COUNT;
    RETURN written;
EXCEPTION WHEN unique_violation THEN
    RETURN 0;
END
$$;
