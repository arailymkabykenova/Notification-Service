-- SIS #3 · Step 7 · partition scheduled_notification by day (RANGE on send_at)
--
-- Why this table: it is the biggest (5M+ rows, grows every day) and SIS #1 keeps 30 days.
-- Without partitions, "delete everything older than 30 days" is a huge DELETE: it scans the whole
-- table, writes WAL for every row, leaves dead tuples for VACUUM. With one partition per day it
-- becomes DROP TABLE of one partition: instant, no dead tuples, no VACUUM.
--
-- Rule: the partition key must be part of every PRIMARY KEY / UNIQUE constraint,
-- so the key becomes (id, send_at).

BEGIN;

CREATE TABLE scheduled_notification_p (
    id          bigint      NOT NULL DEFAULT nextval('scheduled_notification_id_seq'),
    user_id     text        NOT NULL,
    template_id text        NOT NULL,
    params      jsonb       NOT NULL DEFAULT '{}',
    channels    text[]      NOT NULL,
    send_at     timestamptz NOT NULL,
    status      text        NOT NULL DEFAULT 'PENDING',
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, send_at)
) PARTITION BY RANGE (send_at);

-- one partition per day: from the oldest row up to 7 days ahead
DO $$
DECLARE
    d date := (SELECT min(send_at)::date FROM scheduled_notification);
BEGIN
    WHILE d <= current_date + 7 LOOP
        EXECUTE format(
            'CREATE TABLE scheduled_notification_%s PARTITION OF scheduled_notification_p
                 FOR VALUES FROM (%L) TO (%L)',
            to_char(d, 'YYYYMMDD'), d, d + 1);
        d := d + 1;
    END LOOP;
END $$;

-- a safety net for rows outside every range (e.g. send_at far in the future)
CREATE TABLE scheduled_notification_default PARTITION OF scheduled_notification_p DEFAULT;

-- copy the data; PostgreSQL routes every row to its partition by send_at
INSERT INTO scheduled_notification_p SELECT * FROM scheduled_notification;

-- the Scheduler index, declared once on the parent -> created on every partition
CREATE INDEX scheduled_p_pending_send_at_idx
    ON scheduled_notification_p (send_at)
    WHERE status = 'PENDING';

-- swap: the application keeps using the name scheduled_notification
ALTER SEQUENCE scheduled_notification_id_seq OWNED BY NONE;
DROP TABLE scheduled_notification;
ALTER TABLE scheduled_notification_p RENAME TO scheduled_notification;
ALTER SEQUENCE scheduled_notification_id_seq OWNED BY scheduled_notification.id;

COMMIT;

ANALYZE scheduled_notification;

SELECT count(*) AS partitions FROM pg_inherits
WHERE inhparent = 'scheduled_notification'::regclass;
