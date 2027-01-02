CREATE TABLE IF NOT EXISTS events (
 id uuid PRIMARY KEY, client text NOT NULL DEFAULT 'demo', key text NOT NULL,
 body jsonb NOT NULL, created timestamptz NOT NULL DEFAULT now(), UNIQUE(client,key)
);
CREATE TABLE IF NOT EXISTS deliveries (
 event_id uuid PRIMARY KEY REFERENCES events(id),
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','leased','delivered','failed')),
 retry_cycle int NOT NULL DEFAULT 1, attempts_in_cycle int NOT NULL DEFAULT 0,
 next_attempt_at timestamptz DEFAULT now(), expires timestamptz, token uuid,
 last_outcome text
);
CREATE INDEX IF NOT EXISTS due ON deliveries(state,next_attempt_at);
CREATE INDEX IF NOT EXISTS expired ON deliveries(state,expires);
CREATE TABLE IF NOT EXISTS attempts (
 event_id uuid REFERENCES deliveries(event_id), cycle int, number int,
 started timestamptz NOT NULL DEFAULT now(), finished timestamptz,
 outcome text, PRIMARY KEY(event_id,cycle,number)
);
CREATE SCHEMA IF NOT EXISTS receiver;
CREATE TABLE IF NOT EXISTS receiver.receipts (
 event_id uuid PRIMARY KEY, received timestamptz DEFAULT now(), requests int NOT NULL DEFAULT 1
);
