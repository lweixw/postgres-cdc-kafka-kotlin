package outbox

/** Postgres image for the integration tests: postgres:17 by default, newer majors via `./gradlew testPg18 testPg19`. */
internal val POSTGRES_IMAGE: String = System.getProperty("outbox.test.postgresImage", "postgres:17")
