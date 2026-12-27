import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    alias(libs.plugins.kotlin.jvm)
    `java-library`
    `maven-publish`
}

group = "io.github.instantraaamen"
version = "0.1.0-SNAPSHOT"

kotlin {
    explicitApi()
    compilerOptions {
        jvmTarget.set(JvmTarget.JVM_11)
        allWarningsAsErrors.set(true)
    }
}

java {
    sourceCompatibility = JavaVersion.VERSION_11
    targetCompatibility = JavaVersion.VERSION_11
    withSourcesJar()
}

tasks.compileTestKotlin {
    // Virtual time.
    compilerOptions.optIn.add("kotlinx.coroutines.ExperimentalCoroutinesApi")
}

dependencies {
    // Both are part of the public API: `Request`, `ByteString`, `CoroutineScope` and `Flow`.
    api(libs.okhttp)
    api(libs.coroutines.core)

    testImplementation(libs.coroutines.test)
    testImplementation(libs.okhttp.mockwebserver)
    testImplementation(libs.junit)
    testImplementation(libs.kotlin.test)
}

tasks.test {
    // The integration tests run against the server named here, and must run again for another one.
    inputs.property("integrationHost", providers.environmentVariable("PARTYSOCKET_INTEGRATION_HOST").orElse(""))
}

publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
            artifactId = "partysocket"
            pom {
                name.set("kotlin-partysocket")
                description.set("Unofficial Kotlin client for PartyKit and PartyServer: a reconnecting WebSocket with the options of PartySocket.")
                url.set("https://github.com/instantraaamen/kotlin-partysocket")
                licenses {
                    license {
                        name.set("MIT")
                        url.set("https://opensource.org/license/mit")
                    }
                }
            }
        }
    }
}
