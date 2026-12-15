-- CP2 source tables, publication and grants in database capstone.
-- Idempotent: scripts/data.py migrate runs it on fresh and existing volumes.
-- The segment credit ceiling is enforced by the Silver data contract, not here,
-- so an out-of-ceiling source row still reaches CDC and is quarantined (CP3).

CREATE TABLE IF NOT EXISTS crm.accounts (
    id           text PRIMARY KEY CHECK (id ~ '^C-[0-9]+$'),
    display_name text NOT NULL,
    region       text NOT NULL,
    segment      text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status       text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd   bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.orders (
    id         text PRIMARY KEY CHECK (id ~ '^O-[0-9]+$'),
    account_id text NOT NULL REFERENCES crm.accounts (id),
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status     text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id              text PRIMARY KEY CHECK (id ~ '^R-[0-9]+$'),
    account_id      text NOT NULL REFERENCES crm.accounts (id),
    requested_vnd   bigint NOT NULL CHECK (requested_vnd > 0),
    reason          text NOT NULL,
    status          text NOT NULL DEFAULT 'submitted'
                    CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text NOT NULL UNIQUE,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS orders_account_idx ON erp.orders (account_id);
CREATE INDEX IF NOT EXISTS credit_requests_account_idx ON erp.credit_requests (account_id);

-- Bump updated_at on every UPDATE unless the statement sets it explicitly
-- (the seed loader does), so manual CDC tests carry a fresh timestamp.
CREATE OR REPLACE FUNCTION public.day28_touch_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at THEN
        NEW.updated_at := now();
    END IF;
    RETURN NEW;
END $$;

DO $$
DECLARE
    source regclass;
BEGIN
    FOREACH source IN ARRAY ARRAY['crm.accounts', 'erp.orders', 'erp.credit_requests']::regclass[] LOOP
        IF NOT EXISTS (
            SELECT FROM pg_trigger WHERE tgrelid = source AND tgname = 'day28_touch_updated_at'
        ) THEN
            EXECUTE format(
                'CREATE TRIGGER day28_touch_updated_at BEFORE UPDATE ON %s '
                'FOR EACH ROW EXECUTE FUNCTION public.day28_touch_updated_at()', source);
        END IF;
    END LOOP;
END $$;

-- Online feature table that the pipeline publish step upserts (CP3).
CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id          text PRIMARY KEY,
    display_name        text NOT NULL,
    region              text NOT NULL,
    segment             text NOT NULL,
    status              text NOT NULL,
    credit_vnd          bigint NOT NULL,
    confirmed_orders    integer NOT NULL,
    confirmed_total_vnd bigint NOT NULL,
    open_requests       integer NOT NULL,
    gold_version        bigint NOT NULL,
    published_at        timestamptz NOT NULL
);

-- Least privilege. Default privileges in 001 cover new tables; repeat explicitly
-- so the grants also hold on volumes created before those defaults existed.
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'day28_publication') THEN
        CREATE PUBLICATION day28_publication
            FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
    END IF;
END $$;
