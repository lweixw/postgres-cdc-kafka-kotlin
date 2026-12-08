-- Run by `harness check`: compares what reached Kafka (/work/consumed.csv: seq,create_time_ms) with the ledger.
CREATE TEMP TABLE consumed (seq bigint, ms bigint);
\copy consumed FROM '/work/consumed.csv' WITH (FORMAT csv)
CREATE TEMP TABLE received AS
    SELECT seq, to_timestamp(min(ms) / 1000.0) AS first_sent, count(*) AS copies FROM consumed GROUP BY seq;

SELECT
    (SELECT count(*) FROM ledger) AS committed,
    (SELECT count(*) FROM consumed) AS records,
    (SELECT count(*) FROM ledger l WHERE NOT EXISTS (SELECT FROM received r WHERE r.seq = l.seq)) AS missing,
    (SELECT count(*) FROM received r WHERE NOT EXISTS (SELECT FROM ledger l WHERE l.seq = r.seq)) AS phantom,
    (SELECT coalesce(sum(copies - 1), 0) FROM received) AS duplicates,
    -- Longest time from commit to Kafka: the outage a failover caused.
    (SELECT max(r.first_sent - l.created_at) FROM ledger l JOIN received r USING (seq)) AS max_delay
\gset
\echo committed=:committed kafka_records=:records missing=:missing phantom=:phantom duplicates=:duplicates max_delay=:max_delay

SELECT :missing = 0 AND :phantom = 0 AND :committed > 0 AS pass \gset
\if :pass
\echo PASS
\else
\echo 'missing (first 20):'
SELECT seq FROM ledger l WHERE NOT EXISTS (SELECT FROM received r WHERE r.seq = l.seq) ORDER BY seq LIMIT 20;
\echo 'phantom (first 20):'
SELECT seq FROM received r WHERE NOT EXISTS (SELECT FROM ledger l WHERE l.seq = r.seq) ORDER BY seq LIMIT 20;
\echo FAIL
\endif
