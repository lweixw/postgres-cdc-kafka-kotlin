-- Run once as the RDS master user, connected to the service database, e.g.
--   psql "host=<endpoint> dbname=orders user=postgres sslmode=require" \
--        -v publisher_password='...' -f bootstrap.sql
-- Names must match OutboxConfig (publication, slot).

-- Role used by OutboxPublisher. On RDS, REPLICATION comes from membership in rds_replication.
CREATE ROLE outbox_publisher LOGIN PASSWORD :'publisher_password';
GRANT rds_replication TO outbox_publisher;

-- Empty publication: pgoutput requires one; logical decoding messages do not depend on its tables.
CREATE PUBLICATION orders_outbox;

-- Failover-enabled slot (PG17+). Must exist before the first event is written.
-- Alternatively omit this and let OutboxSetup.ensure() create it at publisher startup.
SELECT pg_create_logical_replication_slot('orders_outbox', 'pgoutput', false, false, true);

-- The application role needs nothing extra for pg_logical_emit_message.
