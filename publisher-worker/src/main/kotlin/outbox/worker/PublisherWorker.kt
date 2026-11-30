package outbox.worker

import org.slf4j.LoggerFactory
import outbox.OutboxConfig
import outbox.OutboxPublisher
import outbox.OutboxSetup
import java.sql.DriverManager
import java.util.Properties
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

private val log = LoggerFactory.getLogger("outbox.worker")

/**
 * Standalone publisher: runs OutboxPublisher outside the service so events keep flowing (and WAL keeps
 * draining) during app outages and deploys. Run 2 replicas: one streams the slot, the other stands by.
 *
 * Environment:
 *   DB_URL              jdbc:postgresql://host:5432/db?sslmode=verify-full&sslrootcert=/path/global-bundle.pem
 *   DB_USER, DB_PASSWORD  role with REPLICATION (on RDS: GRANT rds_replication)
 *   OUTBOX_PREFIX, OUTBOX_PUBLICATION, OUTBOX_SLOT   must match the service's OutboxConfig
 *   OUTBOX_ALLOWED_TOPICS  comma-separated topics or prefixes ending in * (e.g. orders.events,audit.*);
 *                          exact names must exist in Kafka or the worker refuses to start
 *   OUTBOX_CREATE_SLOT     true only on the first deployment: creates the slot if missing. Otherwise a
 *                          missing slot fails startup, because it means events were lost (see runbook).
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
    val defaults = OutboxConfig()
    val config = OutboxConfig(
        prefix = env["OUTBOX_PREFIX"] ?: defaults.prefix,
        publication = env["OUTBOX_PUBLICATION"] ?: defaults.publication,
        slot = env["OUTBOX_SLOT"] ?: defaults.slot,
        allowedTopics = env["OUTBOX_ALLOWED_TOPICS"].orEmpty().split(',').map { it.trim() }.filter { it.isNotEmpty() }.toSet(),
    )
    val kafkaProperties = Properties().apply {
        env.filterKeys { it.startsWith("KAFKA_") }.forEach { (name, value) ->
            put(name.removePrefix("KAFKA_").lowercase().replace('_', '.'), value)
        }
    }
    require(kafkaProperties.containsKey("bootstrap.servers")) { "missing environment variable KAFKA_BOOTSTRAP_SERVERS" }

    // Creates the publication if missing (needs CREATE on the database; otherwise bootstrap/Terraform creates it).
    // The slot is only created with OUTBOX_CREATE_SLOT=true, so a lost slot is never silently replaced.
    val createSlot = env["OUTBOX_CREATE_SLOT"].toBoolean()
    DriverManager.getConnection(dbUrl, pgProperties).use { OutboxSetup(config).ensure(it, createSlot) }

    val publisher = OutboxPublisher(dbUrl, pgProperties, kafkaProperties, config)
    val stopped = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread {
        log.info("Stopping publisher worker")
        publisher.close() // flushes Kafka, confirms, releases the slot so the standby takes over immediately
        stopped.countDown()
    })
    publisher.start()
    log.info("Publisher worker started for slot {}", config.slot)

    var wasActive: Boolean? = null
    while (!stopped.await(1, TimeUnit.SECONDS)) {
        val active = publisher.isActive
        if (active != wasActive) {
            wasActive = active
            log.info(if (active) "Now ACTIVE: streaming slot {}" else "Now STANDBY for slot {}", config.slot)
        }
    }
}
