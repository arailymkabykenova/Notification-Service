-- SIS #3 · Step 4 · indexes, one per workload query that needs one
--
-- Rule of thumb from lecture 6: index the columns of the WHERE clause, equality columns first,
-- and only where the query is frequent and selective (returns few rows out of many).

-- Q2 "active push tokens of a user":  WHERE user_id = ? AND active
--   * user_id first: the equality the query searches by
--   * WHERE active  -> PARTIAL index: inactive devices are not even in it (smaller, faster)
--   * INCLUDE (...)  -> COVERING index: platform and push_token are stored in the index leaf,
--                      so PostgreSQL can answer from the index alone (Index Only Scan, no heap visit)
CREATE INDEX device_user_active_idx
    ON device (user_id) INCLUDE (platform, push_token)
    WHERE active;

-- Q3 "is category/channel enabled":  WHERE user_id = ? AND category = ? AND channel = ?
--   UNIQUE also fixes a data bug of the naive schema: nothing stopped two rows for the same setting.
--   INCLUDE (enabled) makes it covering as well.
CREATE UNIQUE INDEX preference_user_category_channel_uq
    ON preference (user_id, category, channel) INCLUDE (enabled);

-- Q4 "template text": 450 rows = 5 pages. A Seq Scan reads 5 pages, an index scan reads ~2-3:
--   the gain is tiny. We still add it because it is the natural key (no duplicate templates).
CREATE UNIQUE INDEX template_id_channel_locale_uq
    ON template (template_id, channel, locale);

-- Q5 Scheduler:  WHERE status = 'PENDING' AND send_at <= now() ORDER BY send_at LIMIT 50
--   PARTIAL index on send_at for PENDING rows only: ~1% of the table is PENDING, so the index is tiny,
--   and it is already ordered by send_at, so "ORDER BY ... LIMIT 50" reads just the first 50 entries.
--   When a row becomes QUEUED/SENT it leaves the index by itself.
CREATE INDEX scheduled_pending_send_at_idx
    ON scheduled_notification (send_at)
    WHERE status = 'PENDING';

-- Q1 (app_user by user_id) already uses the primary-key index: nothing to add.

ANALYZE;   -- refresh planner statistics after the change

SELECT indexrelname AS index, pg_size_pretty(pg_relation_size(indexrelid)) AS size
FROM pg_stat_user_indexes ORDER BY pg_relation_size(indexrelid) DESC;
