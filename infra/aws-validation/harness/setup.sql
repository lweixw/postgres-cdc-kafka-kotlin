-- Run by `harness setup` as the master user. Resets the target: role, publication, empty ledger.
SET client_min_messages = warning;
\getenv pw PUBLISHER_PASSWORD

-- Test-only role: the password is random and the stack is destroyed after the run.
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'outbox_publisher') AS create_role \gset
\if :create_role
CREATE ROLE outbox_publisher LOGIN PASSWORD :'pw';
\else
ALTER ROLE outbox_publisher PASSWORD :'pw';
\endif

-- RDS grants replication through rds_replication; plain Postgres (local dry run) through the attribute.
SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = 'rds_replication') AS rds \gset
\if :rds
GRANT rds_replication TO outbox_publisher;
\else
ALTER ROLE outbox_publisher REPLICATION;
\endif

SELECT NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'validation_outbox') AS create_pub \gset
\if :create_pub
CREATE PUBLICATION validation_outbox;
\endif

-- Ground truth: a row per committed event. Kafka must hold every seq here (missing = lost event) and
-- nothing else (phantom = an event whose transaction is not on this database).
CREATE TABLE IF NOT EXISTS ledger (
    seq        bigint PRIMARY KEY,
    id         uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
TRUNCATE ledger;
CREATE SEQUENCE IF NOT EXISTS ledger_seq;

-- One transaction per event. The envelope is OutboxEvent.encode() built in SQL:
-- version 1, id (16 bytes), topic (u16 length + UTF-8), key (i32 length + bytes), 0 headers, payload (i32 length + bytes).
-- Key and payload are the seq as text.
CREATE OR REPLACE PROCEDURE write_events(n int, pause float8) LANGUAGE plpgsql AS $$
DECLARE
    topic constant text := 'validation.events';
    s bigint;
    i uuid;
    v bytea;
BEGIN
    FOR k IN 1..n LOOP
        s := nextval('ledger_seq');
        i := gen_random_uuid();
        v := convert_to(s::text, 'UTF8');
        INSERT INTO ledger (seq, id) VALUES (s, i);
        PERFORM pg_logical_emit_message(true, 'validation',
            '\x01'::bytea || uuid_send(i) || int2send(length(topic)::int2) || convert_to(topic, 'UTF8')
            || int4send(length(v)) || v || int4send(0) || int4send(length(v)) || v);
        COMMIT;
        PERFORM pg_sleep(pause);
    END LOOP;
END $$;
