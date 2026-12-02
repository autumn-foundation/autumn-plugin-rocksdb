-- The tenant table of the lake test.
CREATE TABLE notes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    body TEXT NOT NULL,
    tenant_id TEXT NOT NULL
);
