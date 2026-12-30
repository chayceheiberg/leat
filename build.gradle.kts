/*
 * Copyright 2026 The Leat Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

plugins {
    `java-library`
    jacoco
    id("com.vanniktech.maven.publish") version "0.37.0"
}

// The Maven group ID is permanent once a release is published, so it lives in one place. Central
// only accepts a namespace you have verified: io.github.<user> needs that GitHub account. The Java
// packages stay dev.leat; they do not have to match the group ID. See docs/releasing.md.
group = "io.github.chayceheiberg"

// main builds a snapshot. The release workflow passes the version from the git tag:
// ./gradlew publishToMavenCentral -PreleaseVersion=0.1.0
version = providers.gradleProperty("releaseVersion").getOrElse("0.3.0-SNAPSHOT")
description = "A temporal, columnar stream processing library for Java, based on the Trill paper."

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// Throughput benchmarks live in their own source set so they never reach the published jar:
// ./gradlew benchmark   (see the task for its options)
sourceSets {
    create("benchmark") {
        compileClasspath += sourceSets.main.get().output
        runtimeClasspath += sourceSets.main.get().output
    }
}

tasks.register<JavaExec>("benchmark") {
    group = "verification"
    description = "Measures throughput and memory for typical queries. Takes minutes."
    classpath = sourceSets["benchmark"].runtimeClasspath
    mainClass = "dev.leat.bench.Benchmarks"
    jvmArgs("-Xms2g", "-Xmx2g")
    // -Pbench=hop     only cases whose name contains "hop"
    // -Pseconds=30    length of each timed run   -Pruns=3   timed runs per case
    // -Psweep=false   skip the batch-size sweep
    for (name in listOf("bench", "seconds", "runs", "sweep")) {
        providers.gradleProperty(name).orNull?.let { systemProperty("bench.$name", it) }
    }
}

tasks.register<JavaExec>("benchmarkCheckpoint") {
    group = "verification"
    description = "Measures how long a checkpoint and a restore take for different amounts of state."
    classpath = sourceSets["benchmark"].runtimeClasspath
    mainClass = "dev.leat.bench.CheckpointBenchmark"
    jvmArgs("-Xms2g", "-Xmx2g")
    // -Pbench=join   only cases whose name contains "join"   -Pruns=15   timed checkpoints per case
    for (name in listOf("bench", "runs", "warmups")) {
        providers.gradleProperty(name).orNull?.let { systemProperty("bench.$name", it) }
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror"))
}

tasks.withType<Javadoc>().configureEach {
    (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:all,-missing", "-quiet")
}

tasks.test {
    useJUnitPlatform()
    finalizedBy(tasks.jacocoTestReport)
}

// Coverage report: build/reports/jacoco/test/html/index.html, and an XML copy for tools.
tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required = true
        html.required = true
    }
}

// A floor, not a target: set just under the measured level so coverage cannot quietly slip.
tasks.jacocoTestCoverageVerification {
    dependsOn(tasks.test)
    violationRules {
        rule {
            limit {
                counter = "LINE"
                minimum = "0.985".toBigDecimal()
            }
            limit {
                counter = "BRANCH"
                minimum = "0.95".toBigDecimal()
            }
        }
    }
}

tasks.check { dependsOn(tasks.jacocoTestCoverageVerification) }

// The release publishes a javadoc jar, so a documentation error should fail the ordinary build
// and not the release.
tasks.check {
    dependsOn(tasks.javadoc)
}

mavenPublishing {
    // Uploads to the Central Portal and stops there. A person presses Publish in the portal, because
    // a published release can never be changed or removed.
    publishToMavenCentral()
    // Sign when a key is configured, which the release workflow does, so local builds and CI need no
    // keys. A release version with no key is refused, because Central rejects unsigned releases and
    // an upload that fails late wastes a version number.
    val hasSigningKey = providers.gradleProperty("signingInMemoryKey").isPresent
    if (hasSigningKey) {
        signAllPublications()
    } else if (providers.gradleProperty("releaseVersion").isPresent) {
        throw GradleException("releaseVersion is set but no signing key is configured (signingInMemoryKey)")
    }

    coordinates(group.toString(), "leat", version.toString())

    pom {
        name = "Leat"
        description = project.description
        inceptionYear = "2026"
        url = "https://github.com/chayceheiberg/leat"
        licenses {
            license {
                name = "The Apache License, Version 2.0"
                url = "https://www.apache.org/licenses/LICENSE-2.0.txt"
                distribution = "repo"
            }
        }
        developers {
            developer {
                id = "chayceheiberg"
                name = "chayceheiberg"
                url = "https://github.com/chayceheiberg"
            }
        }
        scm {
            url = "https://github.com/chayceheiberg/leat"
            connection = "scm:git:https://github.com/chayceheiberg/leat.git"
            developerConnection = "scm:git:ssh://git@github.com/chayceheiberg/leat.git"
        }
        issueManagement {
            system = "GitHub Issues"
            url = "https://github.com/chayceheiberg/leat/issues"
        }
    }
}
