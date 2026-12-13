CREATE TABLE outlast_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL UNIQUE,
    key TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    published_at REAL NOT NULL DEFAULT (unixepoch('subsec')),
    available_at REAL NOT NULL DEFAULT (unixepoch('subsec')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    lease_token TEXT,
    lease_until REAL
);

CREATE INDEX outlast_outbox_key_order ON outlast_outbox (key, id);
