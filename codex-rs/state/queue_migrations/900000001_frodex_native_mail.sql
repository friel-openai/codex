-- Native mail is not editable, reorderable or dispatchable by the user queue.
-- Keep the high migration number out of the upstream queue migration sequence.
CREATE TABLE frodex_native_mail (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    submission_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL,
    payload TEXT,
    UNIQUE(thread_id, message_id)
);

CREATE INDEX frodex_native_mail_unread
    ON frodex_native_mail(thread_id, sequence) WHERE payload IS NOT NULL;
