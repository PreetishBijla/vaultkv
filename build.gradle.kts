plugins {
    `java-library`
    application
    id("com.google.protobuf") version "0.10.1"
    id("me.champeau.jmh") version "0.7.3"
}

group = "io.vaultkv"
version = "0.1.0-SNAPSHOT"

java {
    toolchain { languageVersion = JavaLanguageVersion.of(25) }
}

repositories { mavenCentral() }

val grpcVersion = "1.85.1"
val protobufVersion = "3.25.8" // the line grpc-java is built against
val micrometerVersion = "1.16.0"
val junitVersion = "5.14.1"

dependencies {
    // Networking (Phase 4)
    implementation("io.grpc:grpc-netty-shaded:$grpcVersion")
    implementation("io.grpc:grpc-protobuf:$grpcVersion")
    implementation("io.grpc:grpc-stub:$grpcVersion")
    // Generated stubs reference javax.annotation.Generated
    compileOnly("org.apache.tomcat:annotations-api:6.0.53")

    // Observability (Phase 5)
    implementation("io.micrometer:micrometer-registry-prometheus:$micrometerVersion")
    implementation("org.slf4j:slf4j-api:2.0.17")
    runtimeOnly("ch.qos.logback:logback-classic:1.5.18")

    testImplementation(platform("org.junit:junit-bom:$junitVersion"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

protobuf {
    protoc { artifact = "com.google.protobuf:protoc:$protobufVersion" }
    plugins {
        create("grpc") { artifact = "io.grpc:protoc-gen-grpc-java:$grpcVersion" }
    }
    generateProtoTasks {
        all().configureEach { plugins { create("grpc") } }
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.compilerArgs.add("-Xlint:all,-processing,-serial")
}

// Fast unit tests by default
tasks.test {
    useJUnitPlatform { excludeTags("chaos") }
}

// Slow SIGKILL tests run separately: ./gradlew chaosTest
tasks.register<Test>("chaosTest") {
    group = "verification"
    description = "Runs crash-recovery tests tagged 'chaos'."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("chaos") }
}

jmh {
    jmhVersion = "1.37"
    fork = 1
    warmupIterations = 3
    iterations = 5
}

application {
    mainClass = "io.vaultkv.server.VaultServer"
}

// ./gradlew client --args="put name value"
tasks.register<JavaExec>("client") {
    group = "application"
    description = "Sends one command to a running VaultKV server."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "io.vaultkv.client.VaultCli"
}
