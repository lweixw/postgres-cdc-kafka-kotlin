package outbox.worker

import org.slf4j.LoggerFactory
import outbox.OutboxConfig
import outbox.OutboxPublisher
import outbox.OutboxSetup
import java.sql.DriverManager
import java.util.Properties
import java.util.concurrent.CountDownLatch

/**
 * Standalone publisher: runs OutboxPublisher outside the service so events keep flowing (and WAL keeps
 * draining) during app outages and deploys. Run 2 replicas: one streams the slot, the other stands by.
 *
 * Environment:
 *   DB_URL              jdbc:postgresql://host:5432/db?sslmode=require
 *   DB_USER, DB_PASSWORD  role with REPLICATION (on RDS: GRANT rds_replication)
 *   OUTBOX_PREFIX, OUTBOX_PUBLICATION, OUTBOX_SLOT   must match the service's OutboxConfig
 *   KAFKA_BOOTSTRAP_SERVERS and any other KAFKA_* variable → producer property
 *     (KAFKA_SECURITY_PROTOCOL=SSL → security.protocol=SSL)
 */
private val log = LoggerFactory.getLogger("outbox.worker")

fun main() {
    val env = System.getenv()
    fun required(name: String) = env[name] ?: error("missing environment variable $name")

    val dbUrl = required("DB_URL")
    val pgProperties = Properties().apply {
        put("user", required("DB_USER"))
        put("password", required("DB_PASSWORD"))
    }
    val config = OutboxConfig(
        prefix = env["OUTBOX_PREFIX"] ?: "outbox",
        publication = env["OUTBOX_PUBLICATION"] ?: "outbox_pub",
        slot = env["OUTBOX_SLOT"] ?: "outbox_slot",
    )
    val kafkaProperties = Properties().apply {
        env.filterKeys { it.startsWith("KAFKA_") }.forEach { (name, value) ->
            put(name.removePrefix("KAFKA_").lowercase().replace('_', '.'), value)
        }
    }
    require(kafkaProperties.containsKey("bootstrap.servers")) { "missing environment variable KAFKA_BOOTSTRAP_SERVERS" }

    // Idempotent: creates publication + slot if missing, so the worker can be deployed first.
    DriverManager.getConnection(dbUrl, pgProperties).use { OutboxSetup(config).ensure(it) }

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
    while (stopped.count > 0) {
        val active = publisher.isActive
        if (active != wasActive) {
            wasActive = active
            log.info(if (active) "Now ACTIVE: streaming slot {}" else "Now STANDBY for slot {}", config.slot)
        }
        Thread.sleep(1000)
    }
}
