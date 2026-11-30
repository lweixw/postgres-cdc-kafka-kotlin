-- Run once as the RDS master user, connected to the service database, e.g.
--   psql "host=<endpoint> dbname=orders user=postgres sslmode=verify-full sslrootcert=global-bundle.pem" \
--        -f bootstrap.sql
-- (CA bundle: https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem)
-- Names must match OutboxConfig (publication, slot).

-- Role used by OutboxPublisher. On RDS, REPLICATION comes from membership in rds_replication.
-- Highly sensitive: rds_replication lets it decode every row change in the database and drop or advance
-- the outbox slot. Keep its password in Secrets Manager and only in publisher-worker.
CREATE ROLE outbox_publisher LOGIN;
GRANT rds_replication TO outbox_publisher;
-- Prompts for the password and sends only a SCRAM verifier: the cleartext never reaches shell history,
-- ps output or server logs.
\password outbox_publisher

-- Empty publication: pgoutput requires one; logical decoding messages do not depend on its tables.
CREATE PUBLICATION orders_outbox;

-- Failover-enabled slot (PG17+). Must exist before the first event is written.
-- Alternatively omit this and run publisher-worker's first deployment with OUTBOX_CREATE_SLOT=true
-- (or OutboxSetup.ensure(connection, createSlot = true)).
SELECT pg_create_logical_replication_slot('orders_outbox', 'pgoutput', false, false, true);

-- The application role needs nothing extra for pg_logical_emit_message. Security note: neither does any
-- other role that can connect to this database; see docs/operations.md#security.
