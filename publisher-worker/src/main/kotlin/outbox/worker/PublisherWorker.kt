package outbox.worker

import org.slf4j.LoggerFactory
import outbox.OutboxPublisher
import outbox.OutboxSetup
import java.sql.DriverManager
import java.util.Properties
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

private val log = LoggerFactory.getLogger("outbox.worker")

/**
 * Standalone publisher: runs OutboxPublisher outside the service so events keep flowing (and WAL keeps
 * draining) during app outages and deploys. Run 2 replicas: per outbox, one streams the slot and the other
 * stands by. One worker can serve several outboxes (OUTBOX_NAMES); each gets its own OutboxPublisher, slot
 * and leader election. See docs/multi-outbox.md.
 *
 * Environment:
 *   DB_URL              jdbc:postgresql://host:5432/db?sslmode=verify-full&sslrootcert=/path/global-bundle.pem
 *   DB_USER, DB_PASSWORD  role with REPLICATION (on RDS: GRANT rds_replication)
 *   Outbox selection     see [outboxConfigs]: OUTBOX_PREFIX/PUBLICATION/SLOT/ALLOWED_TOPICS for one outbox,
 *                        or OUTBOX_NAMES plus OUTBOX_<NAME>_* for several. Must match the services' OutboxConfig.
 *                        Exact allowed topics must exist in Kafka or the worker refuses to start.
 *   OUTBOX_CREATE_SLOT     true only on the first deployment: creates missing slots. Otherwise a missing
 *                          slot fails startup, because it means events were lost (see runbook).
 *   KAFKA_BOOTSTRAP_SERVERS and any other KAFKA_* variable → producer property
 *     (KAFKA_SECURITY_PROTOCOL=SASL_SSL → security.protocol=SASL_SSL)
 */
fun main() {
    val env = System.getenv()
    fun required(name: String) = env[name] ?: error("missing environment variable $name")

    val dbUrl = required("DB_URL")
    val pgProperties = Properties().apply {
        put("user", required("DB_USER"))
        put("password", required("DB_PASSWORD"))
    }
    val configs = outboxConfigs(env)
    val kafkaProperties = Properties().apply {
        env.filterKeys { it.startsWith("KAFKA_") }.forEach { (name, value) ->
            put(name.removePrefix("KAFKA_").lowercase().replace('_', '.'), value)
        }
    }
    require(kafkaProperties.containsKey("bootstrap.servers")) { "missing environment variable KAFKA_BOOTSTRAP_SERVERS" }

    // Creates publications if missing (needs CREATE on the database; otherwise bootstrap/Terraform creates them).
    // Slots are only created with OUTBOX_CREATE_SLOT=true, so a lost slot is never silently replaced.
    val createSlot = env["OUTBOX_CREATE_SLOT"].toBoolean()
    DriverManager.getConnection(dbUrl, pgProperties).use { c -> configs.forEach { OutboxSetup(it).ensure(c, createSlot) } }

    val publishers = configs.map { OutboxPublisher(dbUrl, pgProperties, kafkaProperties, it) }
    val stopped = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread {
        log.info("Stopping publisher worker")
        // In parallel: each close() may take up to its shutdown timeout, which must not add up per outbox.
        publishers.map { p -> thread { p.close() } }.forEach { it.join() } // flush Kafka, confirm, release the slots
        stopped.countDown()
    })
    publishers.forEach { it.start() } // throws (worker exits) if any outbox's topics are missing
    log.info("Publisher worker started for slots {}", configs.map { it.slot })

    val wasActive = HashMap<String, Boolean>()
    val outboxes = publishers.zip(configs)
    while (!stopped.await(1, TimeUnit.SECONDS)) {
        outboxes.forEach { (publisher, config) ->
            val active = publisher.isActive
            if (wasActive.put(config.slot, active) != active) {
                log.info(if (active) "Now ACTIVE: streaming slot {}" else "Now STANDBY for slot {}", config.slot)
            }
        }
    }
}
