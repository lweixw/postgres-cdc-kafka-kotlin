import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    kotlin("jvm") version "2.4.21"
    `java-library`
    `maven-publish`
}

group = "outbox"
version = "0.1.0-SNAPSHOT"

repositories { mavenCentral() }

dependencies {
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("org.postgresql:postgresql:42.7.15")
    implementation("org.slf4j:slf4j-api:2.0.20")

    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:6.1.3")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.testcontainers:testcontainers:2.0.5")
    testImplementation("org.testcontainers:testcontainers-postgresql:2.0.5")
    testImplementation("org.testcontainers:testcontainers-kafka:2.0.5")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter:2.0.5")
    testImplementation("org.jetbrains.exposed:exposed-jdbc:1.6.1")
    testRuntimeOnly("org.slf4j:slf4j-simple:2.0.20")
}

// Library bytecode targets Java 21 so services on 21+ can consume it.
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
    withSourcesJar()
}

tasks.test { useJUnitPlatform() }

// The same suite against newer Postgres majors (default is 17): ./gradlew testPg18 testPg19
listOf(18, 19).forEach { major ->
    tasks.register<Test>("testPg$major") {
        description = "Runs the tests against postgres:$major."
        group = "verification"
        testClassesDirs = sourceSets.test.get().output.classesDirs
        classpath = sourceSets.test.get().runtimeClasspath
        useJUnitPlatform()
        systemProperty("outbox.test.postgresImage", "postgres:$major")
    }
}

publishing {
    publications {
        create<MavenPublication>("lib") {
            from(components["java"])
            pom {
                licenses {
                    license {
                        name.set("The Apache License, Version 2.0")
                        url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                    }
                }
            }
        }
    }
}
