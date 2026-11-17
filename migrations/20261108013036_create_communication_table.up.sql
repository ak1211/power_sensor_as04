-- Add up migration script here
CREATE TABLE communication (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,   -- iso8601
    finished_at TEXT,
    status TEXT NOT NULL        -- SUCCESS, TIMEOUT, ERROR
);
 