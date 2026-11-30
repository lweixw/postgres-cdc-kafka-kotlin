import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    kotlin("jvm")
    application
}

repositories { mavenCentral() }

dependencies {
    // In a real service: implementation("outbox:postgres-cdc-kafka-kotlin:0.1.0")
    implementation(project(":"))
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("org.postgresql:postgresql:42.7.15")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.20")

    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:6.1.3")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    compilerOptions {
        jvmTarget.set(JvmTarget.JVM_21)
        // Compile against the Java 21 API even when building on a newer JDK.
        freeCompilerArgs.add("-Xjdk-release=21")
    }
}
java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

application { mainClass.set("example.OrderServiceKt") }

tasks.register<JavaExec>("runMultiOutboxDemo") {
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("example.MultiOutboxDemoKt")
}

tasks.register<JavaExec>("runConsumer") {
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("example.OrderEventsConsumerKt")
}

// Regular `test` skips e2e tests: they need the docker-compose stack.
tasks.test { useJUnitPlatform { excludeTags("e2e") } }

val composeUp by tasks.registering(Exec::class) {
    description = "Starts docker-compose.yml and waits until Postgres and Kafka are healthy"
    workingDir = rootDir
    commandLine("docker", "compose", "up", "-d", "--wait")
}

// The stack is intentionally left running so the published event can be inspected afterwards.
// Tear down with: docker compose down
tasks.register<Test>("e2eTest") {
    description = "End-to-end test against the docker-compose stack"
    group = "verification"
    dependsOn(composeUp)
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform { includeTags("e2e") }
    outputs.upToDateWhen { false }
    testLogging { showStandardStreams = true }
}
