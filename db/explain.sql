-- SIS #3 · query plans of the workload
-- Run before and after every change:  psql -f db/explain.sql > results/sis3/explain-<stage>.txt
--
-- Q1-Q4: what the Dispatcher asks for EVERY delivery (SIS #1: "prefs, tokens ... on miss: read replica").
-- Q5:    what the Scheduler runs every second ("FOR UPDATE SKIP LOCKED" from SIS #1).
-- Q6:    a new scheduled notification (the API with send_at in the future).

\echo '=== Q1 user contact data (by primary key)'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT email, phone, locale, timezone, quiet_from, quiet_to FROM app_user WHERE user_id = 'u-424242';

\echo '=== Q2 active push tokens of a user'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT platform, push_token FROM device WHERE user_id = 'u-424242' AND active;

\echo '=== Q3 is this category/channel enabled for the user'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT enabled FROM preference WHERE user_id = 'u-424242' AND category = 'promo' AND channel = 'push';

\echo '=== Q4 template text'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT body FROM template WHERE template_id = 'tpl_7' AND channel = 'push' AND locale = 'ru';

\echo '=== Q5 scheduler: claim up to 50 due notifications (rolled back, so the data does not change)'
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
WITH due AS (
    SELECT id, send_at FROM scheduled_notification
    WHERE status = 'PENDING' AND send_at <= now()
    ORDER BY send_at
    LIMIT 50
    FOR UPDATE SKIP LOCKED)
UPDATE scheduled_notification s SET status = 'QUEUED'
FROM due WHERE s.id = due.id AND s.send_at = due.send_at
RETURNING s.id;
ROLLBACK;

\echo '=== Q6 insert a scheduled notification (rolled back)'
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
INSERT INTO scheduled_notification (user_id, template_id, channels, send_at)
VALUES ('u-424242', 'tpl_3', ARRAY['push'], now() + interval '1 hour');
ROLLBACK;

\echo '=== Q8 support/analytics: how many notifications were scheduled for one past day'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT status, count(*) FROM scheduled_notification
WHERE send_at >= date_trunc('day', now() - interval '3 days')
  AND send_at <  date_trunc('day', now() - interval '2 days')
GROUP BY status;

\echo '=== Q7 retention: delete notifications older than 30 days (rolled back)'
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
DELETE FROM scheduled_notification WHERE send_at < now() - interval '29 days';
ROLLBACK;
