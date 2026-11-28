-- SIS #3 · Step 2 · test data
--
-- Run:  psql -v users=1000000 -f db/02_seed.sql        (default 1,000,000 users)
-- Generated inside PostgreSQL with generate_series: millions of rows in ~1-2 minutes,
-- much faster than inserting them from Java one by one.
-- Small tables hide every problem (a Seq Scan over 1,000 rows is instant), so we need millions.

\if :{?users}
\else
  \set users 1000000
\endif
\echo seeding for :users users

SET synchronous_commit = off;   -- seed only: do not wait for the WAL flush on every commit

-- 1. users: 1 per id
INSERT INTO app_user (user_id, email, phone, locale, quiet_from, quiet_to)
SELECT 'u-' || n,
       'user' || n || '@example.com',
       '+7701' || lpad(n::text, 7, '0'),
       (ARRAY['ru', 'kk', 'en'])[1 + n % 3],
       CASE WHEN n % 10 = 0 THEN time '23:00' END,
       CASE WHEN n % 10 = 0 THEN time '08:00' END
FROM generate_series(1, :users) AS n;

-- 2. devices: ~1.5 per user, random owner, 10% inactive (old phones)
INSERT INTO device (user_id, platform, push_token, active)
SELECT 'u-' || (1 + floor(random() * :users))::int,
       CASE WHEN random() < 0.6 THEN 'android' ELSE 'ios' END,
       md5(n::text) || md5((n * 7)::text),
       random() > 0.1
FROM generate_series(1, (:users * 3) / 2) AS n;

-- 3. preferences: every (user, category, channel) combination at most once, ~13% of them stored
INSERT INTO preference (user_id, category, channel, enabled)
SELECT 'u-' || u, c, ch, random() < 0.3       -- most stored rows are opt-outs (enabled = false)
FROM generate_series(1, :users) AS u
CROSS JOIN unnest(ARRAY['order_status', 'payment', 'promo', 'news', 'security']) AS c
CROSS JOIN unnest(ARRAY['push', 'email', 'sms']) AS ch
WHERE random() < 0.13;

-- 4. templates: 50 templates x 3 channels x 3 languages = 450 rows (a SMALL table on purpose)
INSERT INTO template (template_id, channel, locale, body)
SELECT 'tpl_' || t, ch, loc, 'Hello {name}, template ' || t || ' in ' || loc
FROM generate_series(1, 50) AS t
CROSS JOIN unnest(ARRAY['push', 'email', 'sms']) AS ch
CROSS JOIN unnest(ARRAY['ru', 'kk', 'en']) AS loc;

-- 5. scheduled notifications: 30 days of history + 2 days ahead, ~5 per user.
--    Old ones are already SENT, future ones are PENDING.
INSERT INTO scheduled_notification (user_id, template_id, params, channels, send_at, status, created_at)
SELECT 'u-' || (1 + floor(random() * :users))::int,
       'tpl_' || (1 + n % 50),
       jsonb_build_object('order_id', n),
       ARRAY['push'],
       ts,
       CASE WHEN ts < now() THEN 'SENT' ELSE 'PENDING' END,
       ts - interval '1 hour'
FROM (SELECT n, now() - interval '30 days' + random() * interval '32 days' AS ts
      FROM generate_series(1, :users * 5) AS n) AS s;

--    plus a backlog of 50,000 notifications that are due right now (the Scheduler's work)
INSERT INTO scheduled_notification (user_id, template_id, channels, send_at, status)
SELECT 'u-' || (1 + floor(random() * :users))::int, 'tpl_1', ARRAY['push'],
       now() - random() * interval '10 minutes', 'PENDING'
FROM generate_series(1, 50000);

-- Fresh statistics for the planner: without this it guesses row counts and picks bad plans.
VACUUM ANALYZE;

SELECT relname AS table, n_live_tup AS rows,
       pg_size_pretty(pg_total_relation_size(relid)) AS size
FROM pg_stat_user_tables ORDER BY n_live_tup DESC;
