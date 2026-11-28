-- SIS #3 · retention: "keep 30 days" (SIS #1) with and without partitions.
-- Run after 04_partitioning.sql. Everything is rolled back, so it can be run many times.
\timing on

\echo '--- A) the BEFORE way: DELETE rows older than 29 days (works on any table)'
BEGIN;
DELETE FROM scheduled_notification WHERE send_at < date_trunc('day', now() - interval '29 days');
ROLLBACK;

\echo '--- B) the partitioned way: drop the oldest day partition'
SELECT c.relname AS oldest_partition
FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'scheduled_notification'::regclass AND c.relname <> 'scheduled_notification_default'
ORDER BY c.relname LIMIT 1 \gset
BEGIN;
ALTER TABLE scheduled_notification DETACH PARTITION :oldest_partition;
DROP TABLE :oldest_partition;
ROLLBACK;
