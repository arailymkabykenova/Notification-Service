-- SIS #3 · Step 1 · "naive" schema (the BEFORE state)
--
-- These are the PostgreSQL tables from the SIS #1 design ("users, devices, prefs, templates, scheduled").
-- On purpose this is the first version a developer would write: every table has a primary key,
-- and NOTHING else is indexed. The BEFORE benchmark runs against exactly this.

DROP TABLE IF EXISTS scheduled_notification CASCADE;
DROP TABLE IF EXISTS preference CASCADE;
DROP TABLE IF EXISTS device CASCADE;
DROP TABLE IF EXISTS template CASCADE;
DROP TABLE IF EXISTS app_user CASCADE;

-- Who we notify and how to reach them.
CREATE TABLE app_user (
    user_id     text PRIMARY KEY,            -- 'u-42', the same id the API receives
    email       text,
    phone       text,
    locale      text        NOT NULL DEFAULT 'ru',
    timezone    text        NOT NULL DEFAULT 'Asia/Almaty',
    quiet_from  time,                        -- quiet hours, NULL = none
    quiet_to    time,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Phones / tablets that receive push. One user has 0..N devices.
CREATE TABLE device (
    device_id   bigserial PRIMARY KEY,
    user_id     text        NOT NULL,        -- no index yet -> Seq Scan on "devices of user"
    platform    text        NOT NULL,        -- 'ios' | 'android'
    push_token  text        NOT NULL,
    active      boolean     NOT NULL DEFAULT true,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Opt-outs. A row exists only when the user changed the default (default = enabled).
CREATE TABLE preference (
    preference_id bigserial PRIMARY KEY,     -- surrogate key: nothing stops duplicates, no index on the lookup
    user_id     text        NOT NULL,
    category    text        NOT NULL,        -- 'promo', 'order_status', ...
    channel     text        NOT NULL,        -- 'push' | 'email' | 'sms'
    enabled     boolean     NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Message texts per channel and language.
CREATE TABLE template (
    template_pk serial PRIMARY KEY,
    template_id text NOT NULL,               -- 'order_delivered'
    channel     text NOT NULL,
    locale      text NOT NULL,
    body        text NOT NULL
);

-- Notifications with send_at in the future. The Scheduler picks the due ones every second.
CREATE TABLE scheduled_notification (
    id          bigserial   PRIMARY KEY,
    user_id     text        NOT NULL,
    template_id text        NOT NULL,
    params      jsonb       NOT NULL DEFAULT '{}',
    channels    text[]      NOT NULL,
    send_at     timestamptz NOT NULL,
    status      text        NOT NULL DEFAULT 'PENDING',   -- PENDING -> QUEUED (picked) / SENT
    created_at  timestamptz NOT NULL DEFAULT now()
);
