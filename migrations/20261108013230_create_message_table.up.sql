-- Add up migration script here
CREATE TABLE message (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    communication_id INTEGER NOT NULL,
    direction TEXT NOT NULL CHECK(direction IN ('TX', 'RX')),
    occurred_at TEXT NOT NULL,
    message TEXT NOT NULL,

    FOREIGN KEY (communication_id)
        REFERENCES communication(id)
);
 