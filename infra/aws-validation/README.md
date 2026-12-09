# AWS failover validation

Checks on real RDS for PostgreSQL 18 what the local `FailoverIntegrationTest` can't: whether the outbox
slot survives each RDS high-availability failover, and whether the publisher resumes without losing
events. Anyone can run it in their own AWS account; nothing in it or in its output is tied to an account.

| Test | Failover | Question |
|---|---|---|
| 1 | Multi-AZ DB instance, `reboot --force-failover` | AWS doesn't document whether logical slots survive |
| 2 | Multi-AZ DB cluster, `failover-db-cluster` | RDS copies slots to the readers asynchronously: any gap? |
| 3 | Read replica promotion with failover-slot sync (PG 17+) | does the synced slot work on RDS? |

Along the way it also exercises: `rds.logical_replication`, a `rds_replication` role creating a failover
slot, `pgoutput` on RDS, TLS `verify-full`, reconnection when the endpoint's DNS moves, and the
`OldestReplicationSlotLag` alarm.

## How it measures

The harness instance (EC2, Docker) runs Kafka, two `publisher-worker`s (one active, one standby) and a
writer. The writer commits one transaction per event, about 40 per second: a row in `ledger` plus the
outbox event, both carrying the same `seq`. `harness check`:

1. waits until the slot has confirmed the current WAL position, so everything committed is in Kafka;
2. reads the whole topic and compares it with `ledger`.

| Result | Meaning | Pass |
|---|---|---|
| `missing` | committed but never reached Kafka: **lost event** | must be 0 |
| `phantom` | in Kafka, but its transaction is not on this database | must be 0 |
| `duplicates` | replays after the failover (at-least-once) | any |
| `max_delay` | longest time from commit to Kafka: the outage the failover caused | record it |

The writer builds the event envelope in SQL (`setup.sql`), not with `OutboxWriter`: the writer side is
not under test, and it keeps the harness to Docker images and shell.

## Isolation, secrets and what leaves the account

**Blast radius.** The stack creates its own VPC (public subnets, no NAT, no inbound rules), security
groups, IAM role, S3 bucket and databases, all tagged `Project=outbox-validation`. It reads nothing and
changes nothing outside the stack: the instance role can only read the stack's bucket, describe the
stack's databases (`outbox-validation*`) and read their master secrets. If a resource with one of its
names already exists, `apply` fails instead of touching it. Every failover command below names the stack's
own identifiers. The optional budget is the one account-level object it creates.

**Secrets.** None is in Terraform state, the repository or S3:

| Secret | Created by | Lives in | Gone at teardown |
|---|---|---|---|
| Instance master password (the replica shares it) | Terraform, as an ephemeral value written only to write-only attributes. RDS can't create a read replica of an instance whose password it manages | the stack's secret `outbox-validation-master`; the harness reads it at run time through the instance role | yes, deleted immediately (no recovery window) |
| Cluster master password | RDS (`manage_master_user_password`) | Secrets Manager | yes, deleted with the cluster |
| Publisher role password | `harness setup` (`openssl rand`) on the harness instance | `/var/lib/harness/publisher.pw` (root, 0600), never leaves the instance | yes, with the instance |
| AWS credentials | instance role | IMDSv2, hop limit 1: the host's `aws` CLI only, not the containers | yes |

Passwords reach `psql` and the workers through environment variables, never command lines. Your own AWS
credentials stay on your machine.

**What leaves the account.** `remote.sh` redacts database endpoints, IP addresses, ARNs, 12-digit
account ids and RDS physical slot names from everything it prints, so the output of the `harness`
commands can be pasted into an issue or the results below. The `aws` commands in this runbook print only
states and event messages. Local Terraform state (`terraform.tfstate`, gitignored) does hold your account
id and ARNs, but no passwords; teardown deletes it.

## Cost

us-east-1 on-demand, approximate; check the AWS pricing calculator for your region.

| Resource | Rate | Hours | Cost |
|---|---|---|---|
| Multi-AZ DB instance, `db.t4g.small` | ~$0.065/h | ~4 | ~$0.30 |
| Read replica, `db.t4g.small` | ~$0.032/h | ~2 | ~$0.10 |
| Multi-AZ DB cluster, 3 × `db.c6gd.medium` (no `db.t*` for clusters) | ~$0.24/h | ~3 | ~$0.75 |
| EC2 `t4g.medium`, public IPv4 | ~$0.04/h | ~8 | ~$0.30 |
| Storage, Secrets Manager, alarms, S3, cross-AZ traffic | | | < $1 |
| **Total** | | | **~$3 (≤ $10)** |

**Destroy the stack when done.** A Multi-AZ DB cluster left running costs hundreds of dollars a month.
Set `TF_VAR_budget_email` (below) to get an email when the month's spend passes $10.

## Prerequisites

- An AWS account you may create resources in (a sandbox account is best), credentials in the shell
  (`AWS_PROFILE`), permissions for RDS, EC2, VPC, IAM, S3, SSM, Secrets Manager, CloudWatch and Budgets.
- A region with RDS for PostgreSQL 18 and 3 Availability Zones offering `t4g.medium`.
- Terraform ≥ 1.11, AWS CLI v2, `jq`, JDK 21 (to build `publisher-worker`).

Every command below runs from this directory, with the region set once:

```
export AWS_REGION=us-east-1
export TF_VAR_budget_email=you@example.com   # optional; an env variable keeps it on every apply
```

## Setup (~20 min)

```
terraform init
terraform apply -var region=$AWS_REGION
./ship.sh                                # builds publisher-worker from this checkout, installs the harness
./remote.sh harness setup                # role, publication, ledger, slot, Kafka topic
./remote.sh harness workers start
./remote.sh harness writer start
./remote.sh harness logs                 # one worker "Now ACTIVE", the other "Now STANDBY"
./remote.sh harness slots                # validation_outbox: active, failover = t
```

`ship.sh` can run before the instance finishes booting; if `harness-update` is not found yet, wait a
minute and run it again.

## Test 1: Multi-AZ DB instance

Repeat 3 times, a few minutes apart, with the writer running:

```
aws rds reboot-db-instance --db-instance-identifier outbox-validation --force-failover \
  --query DBInstance.DBInstanceStatus
aws rds describe-events --source-type db-instance --source-identifier outbox-validation --duration 30 \
  --query 'Events[].[Date,Message]' --output text   # until "Multi-AZ instance failover completed"
./remote.sh harness slots                # still there? failover = t, invalidation_reason empty
./remote.sh harness logs                 # workers reconnected, one ACTIVE
```

Then:

```
./remote.sh harness writer stop
./remote.sh harness check                # PASS, record duplicates and max_delay
```

If the slot is gone after a failover, that is the answer for this topology: the active worker logs
"replication slot validation_outbox does not exist" on every retry (`harness logs`). Record it, then reset
before the alarm test and test 3, which need a live slot:

```
./remote.sh harness writer stop
./remote.sh harness workers stop
./remote.sh harness setup
./remote.sh harness workers start
```

### Alarm

```
./remote.sh harness workers stop
./remote.sh harness writer start         # the slot now holds WAL
aws cloudwatch describe-alarms --alarm-names outbox-validation-slot-lag --query 'MetricAlarms[0].StateValue'
                                         # ALARM within a few minutes: the metric counts logical slots
./remote.sh harness workers start        # back to OK
./remote.sh harness writer stop
./remote.sh harness check
```

## Test 3: Read replica promotion

```
terraform apply -var region=$AWS_REGION -var replica=true          # ~20 min
slot=$(RAW=1 ./remote.sh harness standby-slot) &&
  terraform apply -var region=$AWS_REGION -var replica=true -var synchronized_standby_slots="$slot"
./remote.sh harness writer start
./remote.sh harness slots replica        # validation_outbox: synced = t, temporary = f, failover = t
./remote.sh harness slots replica        # a minute later: confirmed_flush_lsn moved forward
```

A synced slot that is still `temporary = t` can't be used after promotion. Wait until it is `f`. If the
parameter group rejects `synchronized_standby_slots`, record that: RDS then can't hold the publisher back
until the replica has the WAL, and Kafka may get events the promoted replica doesn't have (`phantom` > 0).

Promotion doesn't stop the old primary, so simulate losing it: stop everything that uses it, then promote.
The workers go first, so the promoted replica has a backlog of unpublished events to replay from its
synced slot.

```
./remote.sh harness workers kill
sleep 60                                 # the writer builds a backlog
./remote.sh harness writer stop
aws rds promote-read-replica --db-instance-identifier outbox-validation-replica \
  --query DBInstance.DBInstanceStatus
aws rds describe-db-instances --db-instance-identifier outbox-validation-replica \
  --query 'DBInstances[0].[DBInstanceStatus,ReadReplicaSourceDBInstanceIdentifier]'
                                         # until "available" and None (~5 to 10 min)
./remote.sh harness slots replica        # validation_outbox still there
./remote.sh harness workers start replica
./remote.sh harness writer start replica # a few minutes
./remote.sh harness writer stop replica
./remote.sh harness check replica        # PASS
```

The promoted replica now holds the whole ledger, so `check replica` covers events written before and after
the promotion.

## Test 2: Multi-AZ DB cluster

Replaces the instance and replica with a cluster (~30 min). The harness instance stays. If AWS rejects
gp3 at 20 GiB without `iops` (its API reference and storage guide disagree), use `storage_type = "io1"`,
`allocated_storage = 100`, `iops = 1000` in `main.tf`. If `db.c6gd.medium` isn't offered in the stack's
zones, pass `-var cluster_instance_class=db.m6gd.large` (~$0.52/h).

```
./remote.sh harness writer stop
./remote.sh harness workers stop
terraform apply -var region=$AWS_REGION -var instance=false -var cluster=true
./remote.sh harness setup cluster        # fresh ledger, slot and topic
./remote.sh harness workers start cluster
./remote.sh harness writer start cluster
./remote.sh harness slots cluster-reader # the slot copied to a reader
```

Repeat 3 times, a few minutes apart:

```
aws rds failover-db-cluster --db-cluster-identifier outbox-validation-cluster --query DBCluster.Status
aws rds describe-events --source-type db-cluster --source-identifier outbox-validation-cluster --duration 30 \
  --query 'Events[].[Date,Message]' --output text   # until a new "Completed RDS initiated failover"
./remote.sh harness slots cluster
./remote.sh harness logs
```

Wait for the event, not the cluster status. A failover requested during a backup waits for it, and one
requested right after another waits until the old writer has recovered as a reader (over 10 minutes in our
run), while the status can already read `available`.

Then:

```
./remote.sh harness writer stop cluster
./remote.sh harness check cluster
```

## Teardown

Run it even if a step failed halfway: `destroy` removes whatever the state holds, including a promoted
replica. No final snapshots are taken and automated backups are deleted with the databases.

```
terraform destroy -var region=$AWS_REGION
aws resourcegroupstaggingapi get-resources --tag-filters Key=Project,Values=outbox-validation \
  --query 'length(ResourceTagMappingList)'      # 0 (deleted resources can linger here a few minutes)
aws rds describe-db-instances --query "length(DBInstances[?starts_with(DBInstanceIdentifier, 'outbox-validation')])"
aws rds describe-db-clusters --query "length(DBClusters[?starts_with(DBClusterIdentifier, 'outbox-validation')])"
                                         # both 0
```

If `destroy` failed or anything is left, run `destroy` again: the state is what lets it find the
resources. Only once everything is gone, delete the local state, which holds your account id and ARNs:

```
rm -rf .terraform .terraform.lock.hcl terraform.tfstate terraform.tfstate.backup
```

## Results

ap-southeast-2, RDS for PostgreSQL 18.3, December 2026:

| Test | Slot survived | `check` | Takeover |
|---|---|---|---|
| 1: Multi-AZ DB instance, 5 forced failovers | yes, every time | PASS: committed=34080 missing=0 phantom=0 duplicates=1200 max_delay=32.5s | ~30 s from "failover started" to a worker ACTIVE |
| Alarm | n/a | PASS: committed=48317 missing=0 (max_delay=3m18s, workers stopped on purpose) | ALARM ~3 min after the workers stopped, OK ~1.5 min after they restarted |
| 3: read replica promotion, PG slot sync | yes: `synced = t`, `temporary = f`, `failover = t` before and after promotion | PASS: committed=65236 missing=0 phantom=0 duplicates=1241 (max_delay=6m15s, workers killed and promotion on purpose) | workers resumed from the synced slot as soon as the replica was available |
| 2: Multi-AZ DB cluster, 3 failovers | yes, every time (copied to the readers with `failover = t`) | PASS: committed=64145 missing=0 phantom=0 duplicates=841 max_delay=41s | 1 to 20 s after "Completed RDS initiated failover" |

`OldestReplicationSlotLag` counts the logical slot. The cluster logs "max_replication_slots ... adjusted
from 20 to 35" (and `max_wal_senders` 35 to 50) on every instance start: RDS raising its own minimums,
harmless.

Record per test: the engine version (`aws rds describe-db-instances --db-instance-identifier
outbox-validation --query 'DBInstances[0].EngineVersion'`), slot survived (yes/no), the `check` line and
the takeover time from `harness logs`. All of it is account-free.
Then update the High availability section of the main README.

## Local dry run

The harness also runs against a local Postgres, which checks the scripts without AWS. From the
repository root:

```
./gradlew :publisher-worker:installDist && docker build -t publisher-worker publisher-worker/
docker network create harness
docker run -d --name pg --network harness -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=validation \
  postgres:18 -c wal_level=logical
mkdir -p /tmp/harness/work /tmp/harness/certs && touch /tmp/harness/certs/global-bundle.pem
export DB_HOST=pg MASTER_PASSWORD=postgres SSLMODE=disable WORK=/tmp/harness/work CERTS=/tmp/harness/certs
H=infra/aws-validation/harness/harness.sh
$H setup && $H workers start && $H writer start
sleep 30; docker restart pg; sleep 30   # a disruption
$H writer stop && $H check
docker rm -f pg kafka worker-a worker-b && docker network rm harness
```
